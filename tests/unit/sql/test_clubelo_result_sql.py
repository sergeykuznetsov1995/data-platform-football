"""ClubElo Silver ``clubelo_result`` (#2043, epic #2040).

The production SQL (``dags/sql/silver/clubelo_result.sql``, Trino) is transpiled by
sqlglot to DuckDB and executed over a ``bronze.clubelo_result`` table typed from the
committed bronze schema snapshot (``tests/fixtures/bronze_schemas.json``).

Covers: exact column names / order / Trino types against
``configs/medallion/clubelo_silver/core_schema.yaml`` (table columns + lineage), Silver Charter
Layer A (``audit_file``) and Layer B (``audit_schema`` over a canned Trino DESCRIBE), full-row
preservation for finalized / forecast / unlinked-team matches with the ``has_home_slug`` /
``has_away_slug`` flags and the verbatim ``prior_delta_raw`` text, natural-key dedup
(``rating_date DESC`` then ``fetched_at DESC NULLS LAST`` with the ``_ingested_at DESC`` /
``_batch_id DESC`` / ``row_seq DESC`` tie-breaks), and the NULL natural-key drop rule.
"""
from __future__ import annotations

import importlib.util
import json
from datetime import date, datetime
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

sqlglot = pytest.importorskip('sqlglot')
duckdb = pytest.importorskip('duckdb')

ROOT = Path(__file__).resolve().parents[3]
SQL_PATH = ROOT / 'dags' / 'sql' / 'silver' / 'clubelo_result.sql'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'clubelo_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        'audit_silver_charter_2043_result', AUDIT_SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
BRONZE_COLUMNS = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))[
    'tables']['bronze.clubelo_result']['columns']

# Bronze (fixture, lowercase Trino) -> DuckDB DDL types.
BRONZE_DDL_TYPES = {
    'varchar': 'VARCHAR', 'integer': 'INTEGER', 'bigint': 'BIGINT', 'double': 'DOUBLE',
    'boolean': 'BOOLEAN', 'date': 'DATE', 'timestamp(6)': 'TIMESTAMP',
}
# DuckDB DESCRIBE types -> canonical lowercase Trino types.
DUCKDB_TRINO_TYPES = {
    'VARCHAR': 'varchar', 'INTEGER': 'integer', 'BIGINT': 'bigint', 'DOUBLE': 'double',
    'BOOLEAN': 'boolean', 'DATE': 'date', 'TIMESTAMP': 'timestamp(6)',
}

RATING_DATE = date(2026, 10, 10)
MATCH_DATE = date(2026, 10, 11)


class _FakeCursor:
    """Canned Trino DESCRIBE result for ``audit_schema`` (Layer B, no live Trino)."""

    def __init__(self, cols):
        self._cols = cols

    def execute(self, sql):
        pass

    def fetchall(self):
        # audit_schema reads r[0] (name) and r[1] (type) only.
        return self._cols


def _row(**overrides):
    """One bronze.clubelo_result row: a fully populated finalized match by default."""
    row = {
        'match_date': MATCH_DATE,
        'home_key': 'RealMadrid',
        'away_key': 'Barcelona',
        'home_slug': 'RealMadrid',
        'home_tlc': 'RMA',
        'home_name': 'Real Madrid',
        'home_country': 'ESP',
        'home_rank': 1,
        'away_slug': 'Barcelona',
        'away_tlc': 'BAR',
        'away_name': 'FC Barcelona',
        'away_country': 'ESP',
        'away_rank': 3,
        'prior_delta': -4.5,
        'prior_delta_sigma': 20.1,
        'prior_delta_raw': '-4.5 ±20.1',
        'hfa': 65.0,
        'elo_pct': 0.62,
        'ft': '2-1',
        'et': None,
        'pen': None,
        'game_delta': 12.3,
        'game_delta_sigma': 8.4,
        'post_game_delta': 8.1,
        'post_game_delta_sigma': 7.2,
        'is_final': True,
        'row_seq': 5,
        'rating_date': RATING_DATE,
        'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
        'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
        'model_version': 'web-2026',
        '_batch_id': 'batch-001',
        '_ingested_at': datetime(2026, 12, 7, 12, 0, 0),
        '_source': 'clubelo',
    }
    row.update(overrides)
    return row


def _run_sql(rows: list[dict]) -> tuple[list[dict], list[tuple[str, str]]]:
    """Materialize bronze rows in DuckDB, run the transpiled silver SELECT.

    Returns ``(rows_as_dicts, trino_columns)`` where ``trino_columns`` is the output
    schema as ``(name, canonical lowercase Trino type)`` pairs, in SELECT order.
    """
    con = duckdb.connect(':memory:')
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute('CREATE SCHEMA bronze')
        ddl = ', '.join(f'"{c}" {BRONZE_DDL_TYPES[t]}' for c, t in BRONZE_COLUMNS.items())
        con.execute(f'CREATE TABLE bronze.clubelo_result ({ddl})')
        if rows:
            cols = ', '.join(f'"{c}"' for c in BRONZE_COLUMNS)
            marks = ', '.join('?' for _ in BRONZE_COLUMNS)
            con.executemany(
                f'INSERT INTO bronze.clubelo_result ({cols}) VALUES ({marks})',
                [[row.get(c) for c in BRONZE_COLUMNS] for row in rows],
            )
        sql = sqlglot.transpile(SQL_PATH.read_text(encoding='utf-8'),
                                read='trino', write='duckdb')[0]
        sql = sql.replace('iceberg.bronze.', 'bronze.')
        described = con.execute(f'DESCRIBE SELECT * FROM ({sql})').fetchall()
        trino_cols = [(r[0], DUCKDB_TRINO_TYPES[r[1]]) for r in described]
        cur = con.execute(sql)
        names = [d[0] for d in cur.description]
        out = [dict(zip(names, values)) for values in cur.fetchall()]
    finally:
        con.close()
    return out, trino_cols


# ----------------------------------------------------------------------------- schema & charter


def test_schema_matches_core_schema_yaml():
    _, trino_cols = _run_sql([])
    spec = SCHEMA['tables']['clubelo_result']
    expected = [(c['name'], c['type'].lower()) for c in spec['columns']]
    expected += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    assert [name for name, _ in trino_cols] == [name for name, _ in expected]
    assert dict(trino_cols) == dict(expected)


def test_charter_layer_a_and_layer_b_compliant():
    assert AUDIT.audit_file(SQL_PATH) == []
    _, trino_cols = _run_sql([])
    assert AUDIT.audit_schema(
        _FakeCursor(trino_cols + [('_silver_created_at', 'timestamp(6)')]),
        'clubelo_result') == []


# ------------------------------------------------------------------------------- values


def test_final_and_forecast_rows_with_slug_flags():
    rows, _ = _run_sql([
        _row(),  # finalized Clásico: every column populated, both clubs linked
        _row(  # forecast row: 'Game Δ' still empty, away club has no prior rating
            match_date=date(2026, 10, 12), home_key='AtleticoMadrid',
            home_slug='AtleticoMadrid', home_tlc='ATM', home_name='Atlético Madrid',
            home_rank=5, away_key='Sevilla', away_slug='Sevilla', away_tlc='SEV',
            away_name='Sevilla FC', away_rank=12, prior_delta=None,
            prior_delta_sigma=None, prior_delta_raw='NEW', hfa=48.0, elo_pct=0.55,
            ft=None, game_delta=None, game_delta_sigma=None, post_game_delta=None,
            post_game_delta_sigma=None, is_final=False, row_seq=6,
            _batch_id='batch-002', _ingested_at=datetime(2026, 12, 7, 12, 30, 0),
        ),
        _row(  # unlinked home team: synthetic ~CC:Name key, no slug, empty prior text
            home_key='~ENG:NonLeague', home_slug=None, home_tlc=None,
            home_name='NonLeague FC', home_country=None, home_rank=None,
            away_key='ManCity', away_slug='ManCity', away_tlc='MCI',
            away_name='Manchester City', away_country='ENG', away_rank=2,
            prior_delta=None, prior_delta_sigma=None, prior_delta_raw='',
            hfa=None, elo_pct=None, ft='0-4', game_delta=-3.0, game_delta_sigma=6.5,
            post_game_delta=-2.0, post_game_delta_sigma=5.5, row_seq=9,
            _batch_id='batch-003', _ingested_at=datetime(2026, 12, 7, 13, 0, 0),
        ),
    ])
    assert len(rows) == 3
    assert {(r['home_key'], r['away_key']): r for r in rows} == {
        ('RealMadrid', 'Barcelona'): {
            'match_date': MATCH_DATE,
            'home_key': 'RealMadrid',
            'away_key': 'Barcelona',
            'home_slug': 'RealMadrid',
            'home_tlc': 'RMA',
            'home_name': 'Real Madrid',
            'home_country': 'ESP',
            'home_rank': 1,
            'has_home_slug': True,
            'away_slug': 'Barcelona',
            'away_tlc': 'BAR',
            'away_name': 'FC Barcelona',
            'away_country': 'ESP',
            'away_rank': 3,
            'has_away_slug': True,
            'prior_delta': -4.5,
            'prior_delta_sigma': 20.1,
            'prior_delta_raw': '-4.5 ±20.1',
            'hfa': 65.0,
            'elo_pct': 0.62,
            'ft': '2-1',
            'et': None,
            'pen': None,
            'game_delta': 12.3,
            'game_delta_sigma': 8.4,
            'post_game_delta': 8.1,
            'post_game_delta_sigma': 7.2,
            'is_final': True,
            'row_seq': 5,
            'rating_date': RATING_DATE,
            'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
            'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-001',
            '_bronze_ingested_at': datetime(2026, 12, 7, 12, 0, 0),
            '_bronze_source': 'clubelo',
        },
        ('AtleticoMadrid', 'Sevilla'): {
            'match_date': date(2026, 10, 12),
            'home_key': 'AtleticoMadrid',
            'away_key': 'Sevilla',
            'home_slug': 'AtleticoMadrid',
            'home_tlc': 'ATM',
            'home_name': 'Atlético Madrid',
            'home_country': 'ESP',
            'home_rank': 5,
            'has_home_slug': True,
            'away_slug': 'Sevilla',
            'away_tlc': 'SEV',
            'away_name': 'Sevilla FC',
            'away_country': 'ESP',
            'away_rank': 12,
            'has_away_slug': True,
            'prior_delta': None,
            'prior_delta_sigma': None,
            'prior_delta_raw': 'NEW',
            'hfa': 48.0,
            'elo_pct': 0.55,
            'ft': None,
            'et': None,
            'pen': None,
            'game_delta': None,
            'game_delta_sigma': None,
            'post_game_delta': None,
            'post_game_delta_sigma': None,
            'is_final': False,
            'row_seq': 6,
            'rating_date': RATING_DATE,
            'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
            'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-002',
            '_bronze_ingested_at': datetime(2026, 12, 7, 12, 30, 0),
            '_bronze_source': 'clubelo',
        },
        ('~ENG:NonLeague', 'ManCity'): {
            'match_date': MATCH_DATE,
            'home_key': '~ENG:NonLeague',
            'away_key': 'ManCity',
            'home_slug': None,
            'home_tlc': None,
            'home_name': 'NonLeague FC',
            'home_country': None,
            'home_rank': None,
            'has_home_slug': False,
            'away_slug': 'ManCity',
            'away_tlc': 'MCI',
            'away_name': 'Manchester City',
            'away_country': 'ENG',
            'away_rank': 2,
            'has_away_slug': True,
            'prior_delta': None,
            'prior_delta_sigma': None,
            'prior_delta_raw': '',
            'hfa': None,
            'elo_pct': None,
            'ft': '0-4',
            'et': None,
            'pen': None,
            'game_delta': -3.0,
            'game_delta_sigma': 6.5,
            'post_game_delta': -2.0,
            'post_game_delta_sigma': 5.5,
            'is_final': True,
            'row_seq': 9,
            'rating_date': RATING_DATE,
            'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
            'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-003',
            '_bronze_ingested_at': datetime(2026, 12, 7, 13, 0, 0),
            '_bronze_source': 'clubelo',
        },
    }


# ------------------------------------------------------------------------------- grain rules


def test_dedup_ordering_chain():
    # Same (match_date, home_key, away_key): the later rating_date wins even when its
    # fetch / ingest lineage is older — the forecast row is replaced by the final one.
    rows, _ = _run_sql([
        _row(rating_date=date(2026, 10, 9), is_final=False, ft=None, game_delta=None,
             fetched_at=datetime(2026, 12, 8, 11, 0, 0), _batch_id='batch-900',
             _ingested_at=datetime(2026, 12, 8, 12, 0, 0), _source='src-new'),
        _row(rating_date=RATING_DATE, _batch_id='batch-050',
             _ingested_at=datetime(2026, 12, 7, 12, 0, 0), _source='src-old'),
    ])
    assert len(rows) == 1
    assert rows[0]['rating_date'] == RATING_DATE
    assert rows[0]['is_final'] is True
    assert rows[0]['ft'] == '2-1'
    assert rows[0]['_bronze_batch_id'] == 'batch-050'
    assert rows[0]['_bronze_ingested_at'] == datetime(2026, 12, 7, 12, 0, 0)
    assert rows[0]['_bronze_source'] == 'src-old'

    # Equal rating_date: the newer fetched_at wins.
    rows, _ = _run_sql([
        _row(fetched_at=datetime(2026, 12, 6, 11, 0, 0), _batch_id='batch-900', ft='1-0'),
        _row(fetched_at=datetime(2026, 12, 7, 11, 0, 0), _batch_id='batch-100', ft='2-1'),
    ])
    assert len(rows) == 1
    assert rows[0]['ft'] == '2-1'
    assert rows[0]['_bronze_batch_id'] == 'batch-100'

    # Equal rating_date: a NULL fetched_at sorts last, losing to any non-NULL value
    # even with a newer _ingested_at and a greater _batch_id.
    rows, _ = _run_sql([
        _row(fetched_at=None, _batch_id='batch-900', ft='3-0',
             _ingested_at=datetime(2026, 12, 8, 12, 0, 0)),
        _row(fetched_at=datetime(2026, 12, 7, 11, 0, 0), _batch_id='batch-100', ft='0-0',
             _ingested_at=datetime(2026, 12, 6, 12, 0, 0)),
    ])
    assert len(rows) == 1
    assert rows[0]['ft'] == '0-0'
    assert rows[0]['_bronze_batch_id'] == 'batch-100'

    # Equal rating_date and fetched_at: the newer _ingested_at row wins, lineage and all.
    rows, _ = _run_sql([
        _row(ft='1-0', _batch_id='batch-100', _source='src-old',
             _ingested_at=datetime(2026, 12, 6, 12, 0, 0)),
        _row(ft='2-1', _batch_id='batch-050', _source='src-new',
             _ingested_at=datetime(2026, 12, 7, 12, 0, 0)),
    ])
    assert len(rows) == 1
    assert rows[0]['ft'] == '2-1'
    assert rows[0]['_bronze_batch_id'] == 'batch-050'
    assert rows[0]['_bronze_ingested_at'] == datetime(2026, 12, 7, 12, 0, 0)
    assert rows[0]['_bronze_source'] == 'src-new'

    # Equal rating_date, fetched_at and _ingested_at: the greater _batch_id wins.
    rows, _ = _run_sql([
        _row(ft='1-0', _batch_id='batch-100', row_seq=7),
        _row(ft='2-1', _batch_id='batch-200', row_seq=7),
    ])
    assert len(rows) == 1
    assert rows[0]['ft'] == '2-1'
    assert rows[0]['_bronze_batch_id'] == 'batch-200'

    # Full tie down to row_seq: the greater row_seq wins deterministically.
    rows, _ = _run_sql([
        _row(row_seq=3, ft='1-0'),
        _row(row_seq=9, ft='2-1'),
    ])
    assert len(rows) == 1
    assert rows[0]['row_seq'] == 9
    assert rows[0]['ft'] == '2-1'


def test_null_natural_key_rows_dropped():
    rows, _ = _run_sql([
        _row(home_key='NullDateFC', match_date=None),
        _row(home_key=None, home_name='Keyless FC'),
        _row(home_key='ValidFC', away_key=None),
        _row(home_key='ValidFC', away_key='ValidOppFC', home_name='Valid FC'),
    ])
    assert [(r['home_key'], r['away_key']) for r in rows] == [('ValidFC', 'ValidOppFC')]
