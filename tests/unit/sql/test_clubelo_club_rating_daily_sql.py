"""ClubElo Silver ``clubelo_club_rating_daily`` (#2042, epic #2040).

The production SQL (``dags/sql/silver/clubelo_club_rating_daily.sql``, Trino) is transpiled by
sqlglot to DuckDB and executed over a ``bronze.clubelo_rank_snapshot`` table typed from the
committed bronze schema snapshot (``tests/fixtures/bronze_schemas.json``).

Covers: exact column names / order / Trino types against
``configs/medallion/clubelo_silver/core_schema.yaml`` (table columns + lineage), Silver Charter
Layer A (``audit_file``) and Layer B (``audit_schema`` over a canned Trino DESCRIBE), full-row
preservation for normal / provisional / unlinked-provisional clubs, the TRY_CAST conform of
``elo_delta_1d`` with the verbatim ``elo_delta_1d_raw`` twin, natural-key dedup
(``_ingested_at DESC`` with the ``_batch_id DESC`` tie-break), no forward-fill of missing
``rating_date`` days, and the NULL natural-key drop rule.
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
SQL_PATH = ROOT / 'dags' / 'sql' / 'silver' / 'clubelo_club_rating_daily.sql'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'clubelo_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        'audit_silver_charter_2042', AUDIT_SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
BRONZE_COLUMNS = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))[
    'tables']['bronze.clubelo_rank_snapshot']['columns']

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
    """One bronze.clubelo_rank_snapshot row: a fully populated normal club by default."""
    row = {
        'rating_date': RATING_DATE,
        'club_key': 'RealMadrid',
        'slug': 'RealMadrid',
        'name': 'Real Madrid',
        'country': 'ESP',
        'level': 1,
        'level_group': 'First Tier',
        'level_section': 'A',
        'rank': 1,
        'elo': 1921,
        'elo_precise': 1921.3,
        'golo': 0.033,
        'elo_delta_1d_raw': '+3.2',
        'is_provisional': False,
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
        con.execute(f'CREATE TABLE bronze.clubelo_rank_snapshot ({ddl})')
        if rows:
            cols = ', '.join(f'"{c}"' for c in BRONZE_COLUMNS)
            marks = ', '.join('?' for _ in BRONZE_COLUMNS)
            con.executemany(
                f'INSERT INTO bronze.clubelo_rank_snapshot ({cols}) VALUES ({marks})',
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
    spec = SCHEMA['tables']['clubelo_club_rating_daily']
    expected = [(c['name'], c['type'].lower()) for c in spec['columns']]
    expected += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    assert [name for name, _ in trino_cols] == [name for name, _ in expected]
    assert dict(trino_cols) == dict(expected)


def test_charter_layer_a_and_layer_b_compliant():
    assert AUDIT.audit_file(SQL_PATH) == []
    _, trino_cols = _run_sql([])
    assert AUDIT.audit_schema(
        _FakeCursor(trino_cols + [('_silver_created_at', 'timestamp(6)')]),
        'clubelo_club_rating_daily') == []


# ------------------------------------------------------------------------------- values


def test_normal_and_provisional_clubs_preserved():
    rows, _ = _run_sql([
        _row(),  # normal club, every column populated
        _row(  # provisional club that does have a slug
            club_key='ProvisionalFC', slug='ProvisionalFC', name='Provisional FC',
            country='ENG', level=6, level_group='Sixth Tier', level_section=None,
            rank=None, elo=1500, elo_precise=None, golo=None, elo_delta_1d_raw=None,
            is_provisional=True, _batch_id='batch-002',
            _ingested_at=datetime(2026, 12, 7, 12, 30, 0),
        ),
        _row(  # unlinked provisional club: synthetic ~CC:Name key, no slug
            club_key='~ENG:NonLeague', slug=None, name='NonLeague FC', country=None,
            level=None, level_group=None, level_section=None, rank=None, elo=1483,
            elo_precise=None, golo=None, elo_delta_1d_raw='+1.0', is_provisional=True,
            page_created_at=None, fetched_at=None, _batch_id='batch-003',
            _ingested_at=datetime(2026, 12, 7, 13, 0, 0),
        ),
    ])
    assert len(rows) == 3
    assert {r['club_key']: r for r in rows} == {
        'RealMadrid': {
            'rating_date': RATING_DATE,
            'club_key': 'RealMadrid',
            'slug': 'RealMadrid',
            'name': 'Real Madrid',
            'country': 'ESP',
            'level': 1,
            'level_group': 'First Tier',
            'level_section': 'A',
            'rank': 1,
            'elo': 1921,
            'elo_precise': 1921.3,
            'golo': 0.033,
            'elo_delta_1d': 3.2,
            'elo_delta_1d_raw': '+3.2',
            'is_provisional': False,
            'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
            'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-001',
            '_bronze_ingested_at': datetime(2026, 12, 7, 12, 0, 0),
            '_bronze_source': 'clubelo',
        },
        'ProvisionalFC': {
            'rating_date': RATING_DATE,
            'club_key': 'ProvisionalFC',
            'slug': 'ProvisionalFC',
            'name': 'Provisional FC',
            'country': 'ENG',
            'level': 6,
            'level_group': 'Sixth Tier',
            'level_section': None,
            'rank': None,
            'elo': 1500,
            'elo_precise': None,
            'golo': None,
            'elo_delta_1d': None,
            'elo_delta_1d_raw': None,
            'is_provisional': True,
            'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
            'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-002',
            '_bronze_ingested_at': datetime(2026, 12, 7, 12, 30, 0),
            '_bronze_source': 'clubelo',
        },
        '~ENG:NonLeague': {
            'rating_date': RATING_DATE,
            'club_key': '~ENG:NonLeague',
            'slug': None,
            'name': 'NonLeague FC',
            'country': None,
            'level': None,
            'level_group': None,
            'level_section': None,
            'rank': None,
            'elo': 1483,
            'elo_precise': None,
            'golo': None,
            'elo_delta_1d': 1.0,
            'elo_delta_1d_raw': '+1.0',
            'is_provisional': True,
            'page_created_at': None,
            'fetched_at': None,
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-003',
            '_bronze_ingested_at': datetime(2026, 12, 7, 13, 0, 0),
            '_bronze_source': 'clubelo',
        },
    }


def test_elo_delta_1d_conform_and_raw_twin():
    rows, _ = _run_sql([
        _row(club_key='DeltaZero', elo_delta_1d_raw='+0.00'),
        _row(club_key='DeltaNeg', elo_delta_1d_raw='-0.02'),
        _row(club_key='DeltaBig', elo_delta_1d_raw='+12.5'),
        _row(club_key='DeltaEmpty', elo_delta_1d_raw=''),
        _row(club_key='DeltaBad', elo_delta_1d_raw='bad'),
        _row(club_key='DeltaNull', elo_delta_1d_raw=None),
    ])
    by_key = {r['club_key']: r for r in rows}
    assert by_key['DeltaZero']['elo_delta_1d'] == 0.0
    assert by_key['DeltaNeg']['elo_delta_1d'] == -0.02
    assert by_key['DeltaBig']['elo_delta_1d'] == 12.5
    assert by_key['DeltaEmpty']['elo_delta_1d'] is None
    assert by_key['DeltaBad']['elo_delta_1d'] is None
    assert by_key['DeltaNull']['elo_delta_1d'] is None
    # The raw site text is kept verbatim next to the conform, whatever it holds.
    for key, raw in {'DeltaZero': '+0.00', 'DeltaNeg': '-0.02', 'DeltaBig': '+12.5',
                     'DeltaEmpty': '', 'DeltaBad': 'bad', 'DeltaNull': None}.items():
        assert by_key[key]['elo_delta_1d_raw'] == raw


# ------------------------------------------------------------------------------- grain rules


def test_dedup_by_ingested_at_and_batch_id_tiebreaker():
    # Same (rating_date, club_key): the newer _ingested_at row wins, lineage and all.
    rows, _ = _run_sql([
        _row(club_key='DedupFC', elo=1900, name='Dedup old', model_version='api-legacy',
             _batch_id='batch-100', _ingested_at=datetime(2026, 12, 6, 12, 0, 0),
             _source='src-old'),
        _row(club_key='DedupFC', elo=1921, name='Dedup new', model_version='web-2026',
             _batch_id='batch-050', _ingested_at=datetime(2026, 12, 7, 12, 0, 0),
             _source='src-new'),
    ])
    assert len(rows) == 1
    assert rows[0]['elo'] == 1921
    assert rows[0]['name'] == 'Dedup new'
    assert rows[0]['model_version'] == 'web-2026'
    assert rows[0]['_bronze_batch_id'] == 'batch-050'
    assert rows[0]['_bronze_ingested_at'] == datetime(2026, 12, 7, 12, 0, 0)
    assert rows[0]['_bronze_source'] == 'src-new'

    # Equal _ingested_at: the lexicographically greater _batch_id wins deterministically.
    rows, _ = _run_sql([
        _row(club_key='DedupFC', elo=1900, _batch_id='batch-100',
             _ingested_at=datetime(2026, 12, 7, 12, 0, 0)),
        _row(club_key='DedupFC', elo=1921, _batch_id='batch-200',
             _ingested_at=datetime(2026, 12, 7, 12, 0, 0)),
    ])
    assert len(rows) == 1
    assert rows[0]['elo'] == 1921
    assert rows[0]['_bronze_batch_id'] == 'batch-200'


def test_multiple_dates_kept_without_forward_fill():
    rows, _ = _run_sql([
        _row(rating_date=date(2026, 10, 8), elo=1800),
        _row(rating_date=date(2026, 10, 10), elo=1810),
    ])
    # Exactly the two observed snapshots — no synthetic 2026-10-09 row.
    assert sorted(r['rating_date'] for r in rows) == [date(2026, 10, 8), date(2026, 10, 10)]


def test_null_natural_key_rows_dropped():
    rows, _ = _run_sql([
        _row(club_key='NullDateFC', rating_date=None),
        _row(club_key=None, name='Keyless FC'),
        _row(club_key='ValidFC', name='Valid FC'),
    ])
    assert [(r['club_key'], r['name']) for r in rows] == [('ValidFC', 'Valid FC')]
