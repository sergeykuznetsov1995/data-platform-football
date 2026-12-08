"""ClubElo Silver ``clubelo_club_elo_history`` (#2043, epic #2040).

The production SQL (``dags/sql/silver/clubelo_club_elo_history.sql``, Trino) is
transpiled by sqlglot to DuckDB and executed over ``bronze.clubelo_club_elo_point``
and ``bronze.clubelo_history_manifest`` tables typed from the committed bronze schema
snapshot (``tests/fixtures/bronze_schemas.json``).

Covers: exact column names / order / Trino types against
``configs/medallion/clubelo_silver/core_schema.yaml`` (table columns + lineage), Silver
Charter Layer A (``audit_file``) and Layer B (``audit_schema`` over a canned Trino
DESCRIBE), the manifest fencing (INNER JOIN to ``DISTINCT (slug, _batch_id)`` over
``status='done'``: failed / ``no_page`` / unmanifested batches dropped, duplicate done
manifest rows for the same pair cause no fan-out), the union of all done batches per
slug with the ``(slug, point_date)`` dedup strictly by ``captured_rating_date DESC
NULLS LAST``, ``fetched_at DESC NULLS LAST``, ``_ingested_at DESC``, ``_batch_id
DESC``, ``point_seq DESC`` and every one of the 12 columns taken from the winning row,
the case-sensitive slug partition without cross-match, and the NULL rules: null
natural keys dropped, nullable metadata (``golo`` / ``captured_rating_date`` /
``fetched_at``) preserved.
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
SQL_PATH = ROOT / 'dags' / 'sql' / 'silver' / 'clubelo_club_elo_history.sql'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'clubelo_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        'audit_silver_charter_2043_elo_history', AUDIT_SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
_FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
POINT_COLUMNS = _FIXTURE_TABLES['bronze.clubelo_club_elo_point']['columns']
MANIFEST_COLUMNS = _FIXTURE_TABLES['bronze.clubelo_history_manifest']['columns']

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


class _FakeCursor:
    """Canned Trino DESCRIBE result for ``audit_schema`` (Layer B, no live Trino)."""

    def __init__(self, cols):
        self._cols = cols

    def execute(self, sql):
        pass

    def fetchall(self):
        # audit_schema reads r[0] (name) and r[1] (type) only.
        return self._cols


def _point_row(**overrides):
    """One bronze.clubelo_club_elo_point row: a fully populated vega point by default."""
    row = {
        'slug': 'RealMadrid',
        'point_date': date(2026, 10, 10),
        'point_seq': 1,
        'elo': 1911.5,
        'golo': 0.033,
        'segment_id': 1,
        'captured_rating_date': date(2026, 10, 10),
        'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
        'model_version': 'web-2026',
        '_batch_id': 'batch-001',
        '_ingested_at': datetime(2026, 12, 7, 12, 0, 0),
        '_source': 'clubelo',
    }
    row.update(overrides)
    return row


def _manifest_row(**overrides):
    """One bronze.clubelo_history_manifest row: a successful capture by default.

    The fencing CTE reads only slug / status / _batch_id; the rest makes the row a
    realistic capture (and lets duplicate rows differ physically).
    """
    row = {
        'slug': 'RealMadrid',
        'club_name': 'Real Madrid',
        'status': 'done',
        'captured_rating_date': date(2026, 10, 15),
        'fetched_at': datetime(2026, 12, 6, 8, 0, 0),
        'http_status': 200,
        'error': None,
        'model_version': 'web-2026',
        '_batch_id': 'batch-m001',
        '_ingested_at': datetime(2026, 12, 6, 9, 0, 0),
        '_source': 'clubelo',
    }
    row.update(overrides)
    return row


def _run_sql(
    point_rows: list[dict], manifest_rows: list[dict] = ()
) -> tuple[list[dict], list[tuple[str, str]]]:
    """Materialize bronze rows in DuckDB, run the transpiled silver SELECT.

    Returns ``(rows_as_dicts, trino_columns)`` where ``trino_columns`` is the output
    schema as ``(name, canonical lowercase Trino type)`` pairs, in SELECT order.
    """
    con = duckdb.connect(':memory:')
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute('CREATE SCHEMA bronze')
        for table, columns, rows in (
                ('bronze.clubelo_club_elo_point', POINT_COLUMNS, point_rows),
                ('bronze.clubelo_history_manifest', MANIFEST_COLUMNS, manifest_rows)):
            ddl = ', '.join(f'"{c}" {BRONZE_DDL_TYPES[t]}' for c, t in columns.items())
            con.execute(f'CREATE TABLE {table} ({ddl})')
            if rows:
                cols = ', '.join(f'"{c}"' for c in columns)
                marks = ', '.join('?' for _ in columns)
                con.executemany(
                    f'INSERT INTO {table} ({cols}) VALUES ({marks})',
                    [[row.get(c) for c in columns] for row in rows],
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
    spec = SCHEMA['tables']['clubelo_club_elo_history']
    expected = [(c['name'], c['type'].lower()) for c in spec['columns']]
    expected += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    assert len(trino_cols) == len(expected) == 12  # 9 table columns + 3 lineage
    assert [name for name, _ in trino_cols] == [name for name, _ in expected]
    assert dict(trino_cols) == dict(expected)


def test_charter_layer_a_and_layer_b_compliant():
    assert AUDIT.audit_file(SQL_PATH) == []
    _, trino_cols = _run_sql([])
    assert AUDIT.audit_schema(
        _FakeCursor(trino_cols + [('_silver_created_at', 'timestamp(6)')]),
        'clubelo_club_elo_history') == []


# --------------------------------------------------------------------------- manifest fencing


def test_fencing_done_vs_failed_no_page_and_missing_manifest():
    rows, _ = _run_sql(
        [
            _point_row(slug='DoneFC', point_date=date(2026, 9, 10), elo=1510.0,
                       _batch_id='batch-001'),
            # Only failed / no_page captures for this batch: nothing fences the points.
            _point_row(slug='FailedFC', point_date=date(2026, 9, 11), elo=1410.0,
                       _batch_id='batch-002'),
            _point_row(slug='NoPageFC', point_date=date(2026, 9, 12), elo=1310.0,
                       _batch_id='batch-003'),
            # Batch absent from the manifest entirely: same as failed.
            _point_row(slug='GhostFC', point_date=date(2026, 9, 13), elo=1210.0,
                       _batch_id='batch-004'),
            # Two points fenced by one (slug, _batch_id) done pair.
            _point_row(slug='DupFC', point_date=date(2026, 9, 1), elo=1110.0,
                       _batch_id='batch-005'),
            _point_row(slug='DupFC', point_date=date(2026, 9, 2), elo=1111.0,
                       _batch_id='batch-005'),
            # Fencing is per (slug, _batch_id), not per slug: the done batch point
            # passes while the failed re-capture batch point of the same slug drops.
            _point_row(slug='MixedFC', point_date=date(2026, 9, 5), elo=1610.0,
                       _batch_id='batch-006'),
            _point_row(slug='MixedFC', point_date=date(2026, 9, 6), elo=1611.0,
                       _batch_id='batch-007'),
        ],
        [
            _manifest_row(slug='DoneFC', _batch_id='batch-001'),
            _manifest_row(slug='FailedFC', _batch_id='batch-002', status='failed',
                          club_name=None, error='HTTP 500', http_status=500),
            _manifest_row(slug='NoPageFC', _batch_id='batch-003', status='no_page',
                          club_name=None),
            # Two physical done rows for the same (slug, _batch_id): manifest_done uses
            # SELECT DISTINCT to avoid join-level fan-out before dedup.
            _manifest_row(slug='DupFC', _batch_id='batch-005',
                          club_name='Dup FC first', fetched_at=datetime(2026, 12, 1, 8, 0, 0)),
            _manifest_row(slug='DupFC', _batch_id='batch-005',
                          club_name='Dup FC second', fetched_at=datetime(2026, 12, 6, 8, 0, 0)),
            _manifest_row(slug='MixedFC', _batch_id='batch-006'),
            _manifest_row(slug='MixedFC', _batch_id='batch-007', status='failed',
                          club_name=None, error='HTTP 500', http_status=500),
        ],
    )
    assert len(rows) == 4
    assert {(r['slug'], r['point_date']) for r in rows} == {
        ('DoneFC', date(2026, 9, 10)),
        ('DupFC', date(2026, 9, 1)),
        ('DupFC', date(2026, 9, 2)),
        ('MixedFC', date(2026, 9, 5)),
    }
    # No fan-out from the duplicated done manifest pair: 2 points stay 2 rows, and
    # manifest_done explicitly deduplicates (slug, _batch_id) prior to the join.
    assert sum(1 for r in rows if r['slug'] == 'DupFC') == 2
    assert 'SELECT DISTINCT slug, _batch_id' in SQL_PATH.read_text(encoding='utf-8')


# ---------------------------------------------------------------- multi-batch union & dedup


def test_multi_batch_union_and_dedup_ordering():
    rows, _ = _run_sql(
        [
            # Two done batches on one slug: both point_dates survive (union of done
            # batches, not a replace-by-latest-batch).
            _point_row(slug='UnionFC', point_date=date(2026, 9, 1), elo=1800.1,
                       point_seq=1, _batch_id='batch-u1'),
            _point_row(slug='UnionFC', point_date=date(2026, 10, 15), elo=1900.2,
                       point_seq=2, _batch_id='batch-u2'),
            # CapA: the later captured_rating_date wins even though the loser is
            # newer in fetched_at / _ingested_at / point_seq.
            _point_row(slug='CapA', point_date=date(2026, 8, 1), elo=121.5, golo=0.121,
                       segment_id=12, point_seq=4, captured_rating_date=date(2026, 10, 20),
                       fetched_at=datetime(2026, 12, 1, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 1, 12, 0, 0)),
            _point_row(slug='CapA', point_date=date(2026, 8, 1), elo=115.0, golo=0.115,
                       segment_id=15, point_seq=9, captured_rating_date=date(2026, 10, 15),
                       fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 6, 12, 0, 0)),
            # CapNull: any dated capture beats an undated one (NULLS LAST) even when
            # the undated row is newer everywhere else.
            _point_row(slug='CapNull', point_date=date(2026, 8, 1), elo=101.0, golo=0.101,
                       segment_id=10, point_seq=1, captured_rating_date=date(2026, 10, 1),
                       fetched_at=datetime(2026, 11, 1, 8, 0, 0),
                       _ingested_at=datetime(2026, 11, 1, 12, 0, 0), _batch_id='batch-d000'),
            _point_row(slug='CapNull', point_date=date(2026, 8, 1), elo=199.0, golo=0.199,
                       segment_id=19, point_seq=9, captured_rating_date=None,
                       fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 6, 12, 0, 0), _batch_id='batch-d999'),
            # FetchB: both undated; the later fetched_at wins over a newer _ingested_at.
            _point_row(slug='FetchB', point_date=date(2026, 8, 1), elo=206.0, golo=0.206,
                       segment_id=20, point_seq=1, captured_rating_date=None,
                       fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                       _ingested_at=datetime(2026, 11, 1, 12, 0, 0), _batch_id='batch-d000'),
            _point_row(slug='FetchB', point_date=date(2026, 8, 1), elo=201.0, golo=0.201,
                       segment_id=21, point_seq=9, captured_rating_date=None,
                       fetched_at=datetime(2026, 12, 1, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 6, 12, 0, 0), _batch_id='batch-d999'),
            # FetchNull: both undated; a dated fetch beats a missing one (NULLS LAST)
            # with a newer _ingested_at.
            _point_row(slug='FetchNull', point_date=date(2026, 8, 1), elo=301.0, golo=0.301,
                       segment_id=30, point_seq=1, captured_rating_date=None,
                       fetched_at=datetime(2026, 12, 1, 8, 0, 0),
                       _ingested_at=datetime(2026, 11, 1, 12, 0, 0), _batch_id='batch-d000'),
            _point_row(slug='FetchNull', point_date=date(2026, 8, 1), elo=302.0, golo=0.302,
                       segment_id=31, point_seq=9, captured_rating_date=None,
                       fetched_at=None,
                       _ingested_at=datetime(2026, 12, 6, 12, 0, 0), _batch_id='batch-d999'),
            # IngestC: equal captured / fetched; the newer _ingested_at wins.
            _point_row(slug='IngestC', point_date=date(2026, 8, 1), elo=410.0, golo=0.410,
                       segment_id=40, point_seq=1, captured_rating_date=date(2026, 10, 10),
                       fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 6, 10, 0, 0)),
            _point_row(slug='IngestC', point_date=date(2026, 8, 1), elo=409.0, golo=0.409,
                       segment_id=41, point_seq=9, captured_rating_date=date(2026, 10, 10),
                       fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 6, 9, 0, 0)),
            # BatchD: equal through _ingested_at; the greater _batch_id wins even
            # though its point_seq is smaller.
            _point_row(slug='BatchD', point_date=date(2026, 8, 1), elo=520.0, golo=0.520,
                       segment_id=50, point_seq=1, captured_rating_date=date(2026, 10, 10),
                       fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 6, 9, 0, 0), _batch_id='batch-d200'),
            _point_row(slug='BatchD', point_date=date(2026, 8, 1), elo=510.0, golo=0.510,
                       segment_id=51, point_seq=9, captured_rating_date=date(2026, 10, 10),
                       fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 6, 9, 0, 0), _batch_id='batch-d100'),
            # SeqE: fully tied through _batch_id; the greater point_seq wins.
            _point_row(slug='SeqE', point_date=date(2026, 8, 1), elo=608.0, golo=0.608,
                       segment_id=60, point_seq=8),
            _point_row(slug='SeqE', point_date=date(2026, 8, 1), elo=603.0, golo=0.603,
                       segment_id=61, point_seq=3),
        ],
        [
            _manifest_row(slug='UnionFC', _batch_id='batch-u1'),
            _manifest_row(slug='UnionFC', _batch_id='batch-u2'),
            _manifest_row(slug='CapA', _batch_id='batch-001'),
            _manifest_row(slug='CapNull', _batch_id='batch-d000'),
            _manifest_row(slug='CapNull', _batch_id='batch-d999'),
            _manifest_row(slug='FetchB', _batch_id='batch-d000'),
            _manifest_row(slug='FetchB', _batch_id='batch-d999'),
            _manifest_row(slug='FetchNull', _batch_id='batch-d000'),
            _manifest_row(slug='FetchNull', _batch_id='batch-d999'),
            _manifest_row(slug='IngestC', _batch_id='batch-001'),
            _manifest_row(slug='BatchD', _batch_id='batch-d200'),
            _manifest_row(slug='BatchD', _batch_id='batch-d100'),
            _manifest_row(slug='SeqE', _batch_id='batch-001'),
        ],
    )
    # 2 union points + exactly 1 winner per (slug, point_date) contest.
    assert len(rows) == 9
    by_key = {(r['slug'], r['point_date']): r for r in rows}
    # The earlier done batch point_date is preserved alongside the newer one.
    assert by_key[('UnionFC', date(2026, 9, 1))]['elo'] == 1800.1
    assert by_key[('UnionFC', date(2026, 10, 15))]['elo'] == 1900.2
    # The dedup ladder, one rung at a time.
    assert by_key[('CapA', date(2026, 8, 1))]['elo'] == 121.0 + 0.5
    assert by_key[('CapNull', date(2026, 8, 1))]['elo'] == 101.0
    assert by_key[('FetchB', date(2026, 8, 1))]['elo'] == 206.0
    assert by_key[('FetchNull', date(2026, 8, 1))]['elo'] == 301.0
    assert by_key[('IngestC', date(2026, 8, 1))]['elo'] == 410.0
    assert by_key[('BatchD', date(2026, 8, 1))]['elo'] == 520.0
    assert by_key[('SeqE', date(2026, 8, 1))]['elo'] == 608.0
    # All 12 columns come from the winning row, not a mix of winner and loser.
    assert by_key[('CapA', date(2026, 8, 1))] == {
        'slug': 'CapA',
        'point_date': date(2026, 8, 1),
        'point_seq': 4,
        'elo': 121.5,
        'golo': 0.121,
        'segment_id': 12,
        'captured_rating_date': date(2026, 10, 20),
        'fetched_at': datetime(2026, 12, 1, 8, 0, 0),
        'model_version': 'web-2026',
        '_bronze_batch_id': 'batch-001',
        '_bronze_ingested_at': datetime(2026, 12, 1, 12, 0, 0),
        '_bronze_source': 'clubelo',
    }


# ------------------------------------------------------------------------------- case rules


def test_case_sensitive_slug_no_fanout():
    rows, _ = _run_sql(
        [
            # Same point_date and batch: only the case-sensitive (slug, point_date)
            # partition keeps them two rows; a case-insensitive match would collapse
            # or cross them.
            _point_row(slug='Aldosivi', point_date=date(2026, 10, 10), elo=1901.0,
                       point_seq=1, _batch_id='batch-case'),
            _point_row(slug='aldosivi', point_date=date(2026, 10, 10), elo=1402.0,
                       point_seq=2, _batch_id='batch-case'),
        ],
        [
            _manifest_row(slug='Aldosivi', _batch_id='batch-case'),
            _manifest_row(slug='aldosivi', _batch_id='batch-case'),
        ],
    )
    assert len(rows) == 2
    by_slug = {r['slug']: r for r in rows}
    assert by_slug['Aldosivi']['elo'] == 1901.0
    assert by_slug['Aldosivi']['_bronze_batch_id'] == 'batch-case'
    assert by_slug['aldosivi']['elo'] == 1402.0
    assert by_slug['aldosivi']['_bronze_batch_id'] == 'batch-case'


# ------------------------------------------------------------------------------- null rules


def test_nullable_fields_and_null_natural_key_rows_dropped():
    rows, _ = _run_sql(
        [
            # Nullable metadata stays NULL: golo / captured_rating_date / fetched_at.
            _point_row(slug='NullMetaFC', point_date=date(2026, 10, 10), elo=1710.5,
                       golo=None, captured_rating_date=None, fetched_at=None,
                       _batch_id='batch-n'),
            # NULL natural keys: the row is dropped regardless of the manifest.
            _point_row(slug=None, point_date=date(2026, 10, 10), _batch_id='batch-nullslug'),
            _point_row(slug='NoDateFC', point_date=None, _batch_id='batch-n'),
        ],
        [
            _manifest_row(slug='NullMetaFC', _batch_id='batch-n'),
            # Matching done manifest row for NoDateFC so dropping it isolates
            # WHERE p.point_date IS NOT NULL rather than the manifest join.
            _manifest_row(slug='NoDateFC', _batch_id='batch-n'),
            # A done row with a NULL slug fences nothing (NULL never joins).
            _manifest_row(slug=None, _batch_id='batch-nullslug'),
        ],
    )
    assert len(rows) == 1
    r = rows[0]
    assert r['slug'] == 'NullMetaFC'
    assert r['point_date'] == date(2026, 10, 10)
    assert r['elo'] == 1710.5
    assert r['golo'] is None
    assert r['captured_rating_date'] is None
    assert r['fetched_at'] is None
