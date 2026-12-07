"""ClubElo Silver ``clubelo_club`` (#2042, epic #2040).

The production SQL (``dags/sql/silver/clubelo_club.sql``, Trino) is transpiled by
sqlglot to DuckDB and executed over ``bronze.clubelo_rank_snapshot`` and
``bronze.clubelo_history_manifest`` tables typed from the committed bronze schema
snapshot (``tests/fixtures/bronze_schemas.json``).

Covers: exact column names / order / Trino types against
``configs/medallion/clubelo_silver/core_schema.yaml`` (table columns + lineage), Silver Charter
Layer A (``audit_file``) and Layer B (``audit_schema`` over a canned Trino DESCRIBE), the
latest-snapshot selection per club (``rating_date DESC``, ``_ingested_at DESC``, ``_batch_id
DESC`` tie-break) with every attribute and lineage column taken from the winning row, the
first/last/count-distinct history summary over all snapshot days, the latest ``status='done'``
manifest row (``captured_rating_date DESC NULLS LAST``, then ``fetched_at``, ``_ingested_at``,
``_batch_id``) joined by the case-sensitive slug without fan-out, and the NULL rules: null
natural keys dropped, a null slug never joins the manifest, failed / ``no_page`` captures
ignored.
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
SQL_PATH = ROOT / 'dags' / 'sql' / 'silver' / 'clubelo_club.sql'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'clubelo_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        'audit_silver_charter_2042_club', AUDIT_SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
_FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
SNAPSHOT_COLUMNS = _FIXTURE_TABLES['bronze.clubelo_rank_snapshot']['columns']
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


def _row(**overrides):
    """One bronze.clubelo_rank_snapshot row: a fully populated normal club by default."""
    row = {
        'rating_date': date(2026, 10, 10),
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


def _manifest_row(**overrides):
    """One bronze.clubelo_history_manifest row: a successful capture by default."""
    row = {
        'slug': 'RealMadrid',
        'club_name': 'Real Madrid',
        'status': 'done',
        'captured_rating_date': date(2026, 10, 15),
        'fetched_at': datetime(2026, 12, 6, 8, 0, 0),
        'rating_date': date(2026, 12, 6),
        'first_point': date(2020, 1, 1),
        'last_point': date(2026, 10, 15),
        'elo': 1921,
        'elo_best': 2000,
        'elo_best_reached_on': date(2024, 5, 1),
        'golo': 0.033,
        'matches': 1000,
        'points': 2500,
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
    snapshot_rows: list[dict], manifest_rows: list[dict] = ()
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
                ('bronze.clubelo_rank_snapshot', SNAPSHOT_COLUMNS, snapshot_rows),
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
    spec = SCHEMA['tables']['clubelo_club']
    expected = [(c['name'], c['type'].lower()) for c in spec['columns']]
    expected += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    assert [name for name, _ in trino_cols] == [name for name, _ in expected]
    assert dict(trino_cols) == dict(expected)


def test_charter_layer_a_and_layer_b_compliant():
    assert AUDIT.audit_file(SQL_PATH) == []
    _, trino_cols = _run_sql([])
    assert AUDIT.audit_schema(
        _FakeCursor(trino_cols + [('_silver_created_at', 'timestamp(6)')]),
        'clubelo_club') == []


# ------------------------------------------------------------------- latest snapshot & stats


def test_latest_snapshot_selection_and_lineage():
    rows, _ = _run_sql([
        _row(  # older rating_date: loses entirely
            club_key='LatestFC', rating_date=date(2026, 10, 8), slug='LatestFC',
            name='Latest old', country='OLD', level=4, level_group='Old Tier',
            level_section='Z', is_provisional=True, model_version='api-legacy',
            _batch_id='batch-010', _ingested_at=datetime(2026, 12, 1, 12, 0, 0),
            _source='src-old'),
        _row(  # duplicate on the latest rating_date: older _ingested_at loses
            club_key='LatestFC', rating_date=date(2026, 10, 15), slug='LatestFC',
            name='Latest dup older', country='OLD', level=4, level_group='Old Tier',
            level_section='Z', is_provisional=True, model_version='api-legacy',
            _batch_id='batch-100', _ingested_at=datetime(2026, 12, 6, 12, 0, 0),
            _source='src-old'),
        _row(  # winner: newest rating_date, then newest _ingested_at
            club_key='LatestFC', rating_date=date(2026, 10, 15), slug='LatestFC',
            name='Latest FC', country='ESP', level=1, level_group='First Tier',
            level_section='A', is_provisional=False, model_version='web-2026',
            _batch_id='batch-200', _ingested_at=datetime(2026, 12, 7, 12, 0, 0),
            _source='clubelo'),
        _row(  # (rating_date, _ingested_at) tie: the greater _batch_id wins
            club_key='TieFC', rating_date=date(2026, 10, 15), name='Tie loser',
            _batch_id='batch-100', _ingested_at=datetime(2026, 12, 7, 12, 0, 0)),
        _row(club_key='TieFC', rating_date=date(2026, 10, 15), name='Tie winner',
             _batch_id='batch-200', _ingested_at=datetime(2026, 12, 7, 12, 0, 0)),
    ])
    assert len(rows) == 2
    by_key = {r['club_key']: r for r in rows}
    latest = by_key['LatestFC']
    # Every attribute and lineage column comes from the winning snapshot row.
    assert latest['slug'] == 'LatestFC'
    assert latest['name'] == 'Latest FC'
    assert latest['country'] == 'ESP'
    assert latest['level'] == 1
    assert latest['level_group'] == 'First Tier'
    assert latest['level_section'] == 'A'
    assert latest['is_provisional'] is False
    assert latest['model_version'] == 'web-2026'
    assert latest['_bronze_batch_id'] == 'batch-200'
    assert latest['_bronze_ingested_at'] == datetime(2026, 12, 7, 12, 0, 0)
    assert latest['_bronze_source'] == 'clubelo'
    assert by_key['TieFC']['name'] == 'Tie winner'
    assert by_key['TieFC']['_bronze_batch_id'] == 'batch-200'


def test_rating_date_stats_and_dedup_count_distinct():
    rows, _ = _run_sql([
        _row(club_key='StatsFC', rating_date=date(2026, 10, 8)),
        _row(club_key='StatsFC', rating_date=date(2026, 10, 10)),
        _row(  # duplicate capture of the same day: counted once
            club_key='StatsFC', rating_date=date(2026, 10, 10),
            _ingested_at=datetime(2026, 12, 7, 12, 30, 0)),
        _row(club_key='StatsFC', rating_date=date(2026, 10, 15)),
    ])
    assert len(rows) == 1
    r = rows[0]
    assert r['first_rating_date'] == date(2026, 10, 8)
    assert r['last_rating_date'] == date(2026, 10, 15)
    # Distinct days, not distinct rows: 3 observed rating_dates, not 4 snapshots.
    assert r['rating_days_count'] == 3


# --------------------------------------------------------------------------- manifest join


def test_manifest_latest_done_ordering_and_null_captured_date():
    rows, _ = _run_sql(
        [
            _row(club_key='OrderA', slug='OrderA'),
            _row(club_key='OrderB', slug='OrderB'),
            _row(club_key='OrderC', slug='OrderC'),
            _row(club_key='OrderD', slug='OrderD'),
            _row(club_key='OrderE', slug='OrderE'),
            _row(club_key='OrderF', slug='OrderF'),
        ],
        [
            # A: the newer captured_rating_date row wins.
            _manifest_row(slug='OrderA', club_name='Old Name',
                          captured_rating_date=date(2026, 10, 15)),
            _manifest_row(slug='OrderA', club_name='New Name',
                          captured_rating_date=date(2026, 10, 20)),
            # B: a dated capture beats an undated one even when fetched later (NULLS LAST).
            _manifest_row(slug='OrderB', club_name='Dated Name',
                          captured_rating_date=date(2026, 10, 10),
                          fetched_at=datetime(2026, 12, 1, 8, 0, 0)),
            _manifest_row(slug='OrderB', club_name='Undated Name',
                          captured_rating_date=None,
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0)),
            # C: both undated: the newer fetched_at wins.
            _manifest_row(slug='OrderC', club_name='C older fetch',
                          captured_rating_date=None,
                          fetched_at=datetime(2026, 12, 1, 8, 0, 0)),
            _manifest_row(slug='OrderC', club_name='C newer fetch',
                          captured_rating_date=None,
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0)),
            # D: equal captured_rating_date and fetched_at: newer _ingested_at wins.
            _manifest_row(slug='OrderD', club_name='D older ingest',
                          captured_rating_date=date(2026, 10, 12),
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 6, 9, 0, 0)),
            _manifest_row(slug='OrderD', club_name='D newer ingest',
                          captured_rating_date=date(2026, 10, 12),
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 6, 10, 0, 0)),
            # E: full tie through _ingested_at: the greater _batch_id wins.
            _manifest_row(slug='OrderE', club_name='E loser',
                          captured_rating_date=date(2026, 10, 12),
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 6, 10, 0, 0),
                          _batch_id='batch-m100'),
            _manifest_row(slug='OrderE', club_name='E winner',
                          captured_rating_date=date(2026, 10, 12),
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 6, 10, 0, 0),
                          _batch_id='batch-m200'),
            # F: both undated, one fetch missing: fetched_at DESC NULLS LAST beats
            # the newer _ingested_at of the fetch-less row.
            _manifest_row(slug='OrderF', club_name='F dated fetch',
                          captured_rating_date=None,
                          fetched_at=datetime(2026, 12, 1, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 5, 9, 0, 0)),
            _manifest_row(slug='OrderF', club_name='F null fetch',
                          captured_rating_date=None,
                          fetched_at=None,
                          _ingested_at=datetime(2026, 12, 7, 9, 0, 0)),
        ],
    )
    assert len(rows) == 6
    by_key = {r['club_key']: r for r in rows}
    assert by_key['OrderA']['has_history'] is True
    assert by_key['OrderA']['manifest_club_name'] == 'New Name'
    assert by_key['OrderB']['manifest_club_name'] == 'Dated Name'
    assert by_key['OrderC']['manifest_club_name'] == 'C newer fetch'
    assert by_key['OrderD']['manifest_club_name'] == 'D newer ingest'
    assert by_key['OrderE']['manifest_club_name'] == 'E winner'
    assert by_key['OrderF']['has_history'] is True
    assert by_key['OrderF']['manifest_club_name'] == 'F dated fetch'


def test_manifest_ignores_failed_and_no_page():
    rows, _ = _run_sql(
        [
            _row(club_key='RecoveredFC', slug='RecoveredFC'),
            _row(club_key='BrokenFC', slug='BrokenFC'),
            _row(club_key='AbsentFC', slug='AbsentFC'),
        ],
        [
            # The done capture survives a newer failed re-capture.
            _manifest_row(slug='RecoveredFC', club_name='Recovered FC', status='done',
                          captured_rating_date=date(2026, 10, 10),
                          fetched_at=datetime(2026, 12, 1, 8, 0, 0)),
            _manifest_row(slug='RecoveredFC', status='failed', club_name=None,
                          error='HTTP 500', http_status=500,
                          captured_rating_date=None,
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0)),
            # Only failed / no_page rows: nothing to join.
            _manifest_row(slug='BrokenFC', status='failed', club_name=None,
                          error='HTTP 500', http_status=500),
            _manifest_row(slug='BrokenFC', status='no_page', club_name=None),
        ],
    )
    assert len(rows) == 3
    by_key = {r['club_key']: r for r in rows}
    assert by_key['RecoveredFC']['has_history'] is True
    assert by_key['RecoveredFC']['manifest_club_name'] == 'Recovered FC'
    assert by_key['BrokenFC']['has_history'] is False
    assert by_key['BrokenFC']['manifest_club_name'] is None
    # A club absent from the manifest entirely looks the same.
    assert by_key['AbsentFC']['has_history'] is False
    assert by_key['AbsentFC']['manifest_club_name'] is None


def test_provisional_null_slug_never_joins_manifest():
    rows, _ = _run_sql(
        [
            _row(club_key='~ARG:Prov', slug=None, name='Prov FC', is_provisional=True),
        ],
        [
            # Even a done manifest row cannot match a NULL slug.
            _manifest_row(slug=None, club_name='Ghost FC', status='done'),
        ],
    )
    assert len(rows) == 1
    r = rows[0]
    assert r['club_key'] == '~ARG:Prov'
    assert r['slug'] is None
    assert r['has_history'] is False
    assert r['manifest_club_name'] is None


def test_provisional_with_slug_joins_manifest():
    rows, _ = _run_sql(
        [
            _row(club_key='ProvLinked', slug='ProvLinked', name='Prov Linked',
                 is_provisional=True),
        ],
        [
            _manifest_row(slug='ProvLinked', club_name='Prov Linked Manifest',
                          status='done'),
        ],
    )
    assert len(rows) == 1
    assert rows[0]['is_provisional'] is True
    assert rows[0]['slug'] == 'ProvLinked'
    assert rows[0]['has_history'] is True
    assert rows[0]['manifest_club_name'] == 'Prov Linked Manifest'


def test_case_sensitive_slug_join_no_fanout():
    rows, _ = _run_sql(
        [
            _row(club_key='Aldosivi', slug='Aldosivi', name='Aldosivi'),
            _row(club_key='aldosivi', slug='aldosivi', name='aldosivi'),
        ],
        [
            _manifest_row(slug='Aldosivi', club_name='Aldosivi Upper'),
            _manifest_row(slug='aldosivi', club_name='Aldosivi Lower'),
        ],
    )
    # Two distinct clubs, each strictly matched to its own case: no fan-out, no cross-match.
    assert len(rows) == 2
    by_key = {r['club_key']: r for r in rows}
    assert by_key['Aldosivi']['manifest_club_name'] == 'Aldosivi Upper'
    assert by_key['Aldosivi']['has_history'] is True
    assert by_key['aldosivi']['manifest_club_name'] == 'Aldosivi Lower'
    assert by_key['aldosivi']['has_history'] is True


def test_done_manifest_with_null_club_name_sets_has_history_true():
    rows, _ = _run_sql(
        [_row(club_key='NoNameFC', slug='NoNameFC')],
        [_manifest_row(slug='NoNameFC', club_name=None, status='done')],
    )
    assert len(rows) == 1
    assert rows[0]['has_history'] is True
    assert rows[0]['manifest_club_name'] is None


# ------------------------------------------------------------------------------- null rules


def test_null_natural_key_rows_dropped():
    rows, _ = _run_sql([
        _row(club_key='NullDateFC', rating_date=None),
        _row(club_key=None, name='Keyless FC'),
        _row(club_key='ValidFC', name='Valid FC'),
    ])
    assert [(r['club_key'], r['name']) for r in rows] == [('ValidFC', 'Valid FC')]
