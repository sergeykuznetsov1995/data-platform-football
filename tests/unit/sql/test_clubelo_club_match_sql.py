"""ClubElo Silver ``clubelo_club_match`` (#2043, epic #2040).

The production SQL (``dags/sql/silver/clubelo_club_match.sql``, Trino) is
transpiled by sqlglot to DuckDB and executed over ``bronze.clubelo_club_match``
and ``bronze.clubelo_history_manifest`` tables typed from the committed bronze
schema snapshot (``tests/fixtures/bronze_schemas.json``).

Covers: exact column names / order / Trino types against
``configs/medallion/clubelo_silver/core_schema.yaml`` (table columns + lineage),
Silver Charter Layer A (``audit_file``) and Layer B (``audit_schema`` over a
canned Trino DESCRIBE), latest-``status='done'`` manifest batch fencing per
``slug`` so positional ``row_seq`` rows from different captures never mix, full
manifest ordering (``captured_rating_date DESC NULLS LAST``, ``fetched_at DESC
NULLS LAST``, ``_ingested_at DESC``, ``_batch_id DESC``) with failed/``no_page``
captures ignored and no fan-out on duplicate done manifest rows, case-sensitive
``slug`` isolation, defensive within-batch dedup on ``(slug, row_seq)``,
``has_opp_slug`` and pre/post-match column preservation, and the NULL natural-key
drop rule.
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
SQL_PATH = ROOT / 'dags' / 'sql' / 'silver' / 'clubelo_club_match.sql'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'clubelo_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        'audit_silver_charter_2043_club_match', AUDIT_SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
_FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']
MATCH_COLUMNS = _FIXTURE_TABLES['bronze.clubelo_club_match']['columns']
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


def _match_row(**overrides):
    """One bronze.clubelo_club_match row: a completed match with linked opponent by default."""
    row = {
        'slug': 'RealMadrid',
        'captured_rating_date': date(2026, 10, 15),
        'row_seq': 0,
        'match_date': date(2026, 10, 10),
        'venue': 'H',
        'opp_slug': 'Barcelona',
        'opp_tlc': 'BAR',
        'opp_name': 'Barcelona',
        'opp_country': 'ESP',
        'opp_rank': 3,
        'prior_delta': 45.2,
        'prior_delta_sigma': 12.1,
        'hfa': 65.0,
        'elo_pct': 0.58,
        'ft': '2-1',
        'et': None,
        'pen': None,
        'game_delta': 110.5,
        'game_delta_sigma': 80.0,
        'post_game_delta': 52.0,
        'post_game_delta_sigma': 11.8,
        'elo_change': 6.8,
        'new_elo': 1928,
        'new_rank': 1,
        'has_result': True,
        'fetched_at': datetime(2026, 12, 6, 8, 0, 0),
        'model_version': 'web-2026',
        '_batch_id': 'batch-m001',
        '_ingested_at': datetime(2026, 12, 6, 9, 0, 0),
        '_source': 'clubelo_html',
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
        'first_point': date(2022, 10, 1),
        'last_point': date(2026, 10, 15),
        'elo': 1928,
        'elo_best': 2000,
        'elo_best_reached_on': date(2024, 5, 1),
        'golo': 0.033,
        'matches': 16,
        'points': 1500,
        'http_status': 200,
        'error': None,
        'model_version': 'web-2026',
        '_batch_id': 'batch-m001',
        '_ingested_at': datetime(2026, 12, 6, 9, 0, 0),
        '_source': 'clubelo_html',
    }
    row.update(overrides)
    return row


def _run_sql(
    match_rows: list[dict], manifest_rows: list[dict] = ()
) -> tuple[list[dict], list[tuple[str, str]]]:
    """Materialize bronze rows in DuckDB, run the transpiled silver SELECT."""
    con = duckdb.connect(':memory:')
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute('CREATE SCHEMA bronze')
        for table, columns, rows in (
                ('bronze.clubelo_club_match', MATCH_COLUMNS, match_rows),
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
    spec = SCHEMA['tables']['clubelo_club_match']
    expected = [(c['name'], c['type'].lower()) for c in spec['columns']]
    expected += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    assert len(expected) == 31
    assert [name for name, _ in trino_cols] == [name for name, _ in expected]
    assert dict(trino_cols) == dict(expected)


def test_charter_layer_a_and_layer_b_compliant():
    assert AUDIT.audit_file(SQL_PATH) == []
    _, trino_cols = _run_sql([])
    assert AUDIT.audit_schema(
        _FakeCursor(trino_cols + [('_silver_created_at', 'timestamp(6)')]),
        'clubelo_club_match') == []


# ----------------------------------------------------------------------------- manifest fencing


def test_latest_done_batch_fencing_no_row_seq_mixing():
    # Old done batch has 3 rows (row_seq 0, 1, 2); newer done batch has 2 rows (0, 1).
    # Only the newer batch survives; row_seq 2 from the old batch must NOT leak in.
    rows, _ = _run_sql(
        [
            _match_row(row_seq=0, opp_name='Old 0', _batch_id='batch-old',
                       captured_rating_date=date(2026, 10, 10)),
            _match_row(row_seq=1, opp_name='Old 1', _batch_id='batch-old',
                       captured_rating_date=date(2026, 10, 10)),
            _match_row(row_seq=2, opp_name='Old 2', _batch_id='batch-old',
                       captured_rating_date=date(2026, 10, 10)),
            _match_row(row_seq=0, opp_name='New 0', _batch_id='batch-new',
                       captured_rating_date=date(2026, 10, 20)),
            _match_row(row_seq=1, opp_name='New 1', _batch_id='batch-new',
                       captured_rating_date=date(2026, 10, 20)),
        ],
        [
            _manifest_row(_batch_id='batch-old', captured_rating_date=date(2026, 10, 10)),
            _manifest_row(_batch_id='batch-new', captured_rating_date=date(2026, 10, 20)),
        ],
    )
    assert len(rows) == 2
    by_seq = {r['row_seq']: r for r in rows}
    assert set(by_seq) == {0, 1}
    assert by_seq[0]['opp_name'] == 'New 0'
    assert by_seq[0]['_bronze_batch_id'] == 'batch-new'
    assert by_seq[1]['opp_name'] == 'New 1'
    assert by_seq[1]['_bronze_batch_id'] == 'batch-new'


def test_manifest_latest_done_ordering_and_ignores_failed_no_page():
    rows, _ = _run_sql(
        [
            # A: captured_rating_date DESC wins
            _match_row(slug='ClubA', opp_name='A old', _batch_id='b-a1'),
            _match_row(slug='ClubA', opp_name='A new', _batch_id='b-a2'),
            # B: dated capture beats undated even if undated fetched later (NULLS LAST)
            _match_row(slug='ClubB', opp_name='B dated', _batch_id='b-b1'),
            _match_row(slug='ClubB', opp_name='B undated', _batch_id='b-b2'),
            # C: both undated -> fetched_at DESC NULLS LAST wins
            _match_row(slug='ClubC', opp_name='C null fetch', _batch_id='b-c1'),
            _match_row(slug='ClubC', opp_name='C dated fetch', _batch_id='b-c2'),
            # D: equal captured_rating_date & fetched_at -> _ingested_at DESC wins
            _match_row(slug='ClubD', opp_name='D old ingest', _batch_id='b-d1'),
            _match_row(slug='ClubD', opp_name='D new ingest', _batch_id='b-d2'),
            # E: tie through _ingested_at -> _batch_id DESC wins
            _match_row(slug='ClubE', opp_name='E low batch', _batch_id='b-e100'),
            _match_row(slug='ClubE', opp_name='E high batch', _batch_id='b-e200'),
            # F: newer failed / no_page does not displace prior done; duplicate done no fan-out
            _match_row(slug='ClubF', opp_name='F done', _batch_id='b-f1'),
            _match_row(slug='ClubF', opp_name='F failed', _batch_id='b-f2'),
            # G: only failed / no_page / unmanifested -> dropped completely
            _match_row(slug='ClubG', opp_name='G failed', _batch_id='b-g1'),
            _match_row(slug='ClubG', opp_name='G unmanifested', _batch_id='b-g2'),
        ],
        [
            _manifest_row(slug='ClubA', _batch_id='b-a1', captured_rating_date=date(2026, 10, 10)),
            _manifest_row(slug='ClubA', _batch_id='b-a2', captured_rating_date=date(2026, 10, 20)),
            _manifest_row(slug='ClubB', _batch_id='b-b1', captured_rating_date=date(2026, 10, 10),
                          fetched_at=datetime(2026, 12, 1, 8, 0, 0)),
            _manifest_row(slug='ClubB', _batch_id='b-b2', captured_rating_date=None,
                          fetched_at=datetime(2026, 12, 7, 8, 0, 0)),
            _manifest_row(slug='ClubC', _batch_id='b-c1', captured_rating_date=None,
                          fetched_at=None, _ingested_at=datetime(2026, 12, 7, 9, 0, 0)),
            _manifest_row(slug='ClubC', _batch_id='b-c2', captured_rating_date=None,
                          fetched_at=datetime(2026, 12, 1, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 5, 9, 0, 0)),
            _manifest_row(slug='ClubD', _batch_id='b-d1', captured_rating_date=date(2026, 10, 12),
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 6, 9, 0, 0)),
            _manifest_row(slug='ClubD', _batch_id='b-d2', captured_rating_date=date(2026, 10, 12),
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 6, 10, 0, 0)),
            _manifest_row(slug='ClubE', _batch_id='b-e100', captured_rating_date=date(2026, 10, 12),
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 6, 10, 0, 0)),
            _manifest_row(slug='ClubE', _batch_id='b-e200', captured_rating_date=date(2026, 10, 12),
                          fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                          _ingested_at=datetime(2026, 12, 6, 10, 0, 0)),
            # Duplicate done rows for ClubF same batch + newer failed & no_page attempts
            _manifest_row(slug='ClubF', _batch_id='b-f1', status='done',
                          captured_rating_date=date(2026, 10, 10)),
            _manifest_row(slug='ClubF', _batch_id='b-f1', status='done',
                          captured_rating_date=date(2026, 10, 10)),
            _manifest_row(slug='ClubF', _batch_id='b-f2', status='failed',
                          captured_rating_date=date(2026, 10, 25), http_status=500),
            _manifest_row(slug='ClubF', _batch_id='b-f3', status='no_page',
                          captured_rating_date=date(2026, 10, 26), http_status=302),
            _manifest_row(slug='ClubG', _batch_id='b-g1', status='failed', http_status=500),
        ],
    )
    assert len(rows) == 6
    by_slug = {r['slug']: r for r in rows}
    assert by_slug['ClubA']['opp_name'] == 'A new'
    assert by_slug['ClubB']['opp_name'] == 'B dated'
    assert by_slug['ClubC']['opp_name'] == 'C dated fetch'
    assert by_slug['ClubD']['opp_name'] == 'D new ingest'
    assert by_slug['ClubE']['opp_name'] == 'E high batch'
    assert by_slug['ClubF']['opp_name'] == 'F done'
    assert 'ClubG' not in by_slug


def test_case_sensitive_slug_no_fanout():
    rows, _ = _run_sql(
        [
            _match_row(slug='Aldosivi', opp_name='Opp Upper', _batch_id='b-up'),
            _match_row(slug='aldosivi', opp_name='Opp Lower', _batch_id='b-lo'),
        ],
        [
            _manifest_row(slug='Aldosivi', _batch_id='b-up'),
            _manifest_row(slug='aldosivi', _batch_id='b-lo'),
        ],
    )
    assert len(rows) == 2
    by_slug = {r['slug']: r for r in rows}
    assert by_slug['Aldosivi']['opp_name'] == 'Opp Upper'
    assert by_slug['Aldosivi']['_bronze_batch_id'] == 'b-up'
    assert by_slug['aldosivi']['opp_name'] == 'Opp Lower'
    assert by_slug['aldosivi']['_bronze_batch_id'] == 'b-lo'


def test_defensive_dedup_within_same_batch():
    # Two rows with the same (slug, row_seq) inside the winning batch: newer fetched_at /
    # _ingested_at wins deterministically.
    rows, _ = _run_sql(
        [
            _match_row(slug='DupClub', row_seq=0, opp_name='Older fetch', _batch_id='b-win',
                       captured_rating_date=date(2026, 10, 15),
                       fetched_at=datetime(2026, 12, 6, 8, 0, 0),
                       _ingested_at=datetime(2026, 12, 6, 9, 0, 0)),
            _match_row(slug='DupClub', row_seq=0, opp_name='Newer fetch', _batch_id='b-win',
                       captured_rating_date=date(2026, 10, 15),
                       fetched_at=datetime(2026, 12, 6, 8, 30, 0),
                       _ingested_at=datetime(2026, 12, 6, 9, 30, 0)),
        ],
        [_manifest_row(slug='DupClub', _batch_id='b-win')],
    )
    assert len(rows) == 1
    assert rows[0]['opp_name'] == 'Newer fetch'
    assert rows[0]['fetched_at'] == datetime(2026, 12, 6, 8, 30, 0)
    assert rows[0]['_bronze_ingested_at'] == datetime(2026, 12, 6, 9, 30, 0)


# ----------------------------------------------------------------------------- values & nulls


def test_values_has_opp_slug_and_pre_vs_post_match():
    rows, _ = _run_sql(
        [
            _match_row(row_seq=0),
            _match_row(
                row_seq=1, match_date=date(2026, 10, 18), venue='A',
                opp_slug=None, opp_tlc=None, opp_name='Unranked FC', opp_country='ESP',
                opp_rank=None, prior_delta=None, prior_delta_sigma=None, hfa=None,
                elo_pct=None, ft=None, et=None, pen=None, game_delta=None,
                game_delta_sigma=None, post_game_delta=None, post_game_delta_sigma=None,
                elo_change=None, new_elo=None, new_rank=None, has_result=False,
                captured_rating_date=None,
            ),
        ],
        [_manifest_row()],
    )
    assert len(rows) == 2
    by_seq = {r['row_seq']: r for r in rows}
    assert by_seq[0] == {
        'slug': 'RealMadrid',
        'row_seq': 0,
        'match_date': date(2026, 10, 10),
        'venue': 'H',
        'opp_slug': 'Barcelona',
        'opp_tlc': 'BAR',
        'opp_name': 'Barcelona',
        'opp_country': 'ESP',
        'opp_rank': 3,
        'has_opp_slug': True,
        'prior_delta': 45.2,
        'prior_delta_sigma': 12.1,
        'hfa': 65.0,
        'elo_pct': 0.58,
        'ft': '2-1',
        'et': None,
        'pen': None,
        'game_delta': 110.5,
        'game_delta_sigma': 80.0,
        'post_game_delta': 52.0,
        'post_game_delta_sigma': 11.8,
        'elo_change': 6.8,
        'new_elo': 1928,
        'new_rank': 1,
        'has_result': True,
        'captured_rating_date': date(2026, 10, 15),
        'fetched_at': datetime(2026, 12, 6, 8, 0, 0),
        'model_version': 'web-2026',
        '_bronze_batch_id': 'batch-m001',
        '_bronze_ingested_at': datetime(2026, 12, 6, 9, 0, 0),
        '_bronze_source': 'clubelo_html',
    }
    assert by_seq[1] == {
        'slug': 'RealMadrid',
        'row_seq': 1,
        'match_date': date(2026, 10, 18),
        'venue': 'A',
        'opp_slug': None,
        'opp_tlc': None,
        'opp_name': 'Unranked FC',
        'opp_country': 'ESP',
        'opp_rank': None,
        'has_opp_slug': False,
        'prior_delta': None,
        'prior_delta_sigma': None,
        'hfa': None,
        'elo_pct': None,
        'ft': None,
        'et': None,
        'pen': None,
        'game_delta': None,
        'game_delta_sigma': None,
        'post_game_delta': None,
        'post_game_delta_sigma': None,
        'elo_change': None,
        'new_elo': None,
        'new_rank': None,
        'has_result': False,
        'captured_rating_date': None,
        'fetched_at': datetime(2026, 12, 6, 8, 0, 0),
        'model_version': 'web-2026',
        '_bronze_batch_id': 'batch-m001',
        '_bronze_ingested_at': datetime(2026, 12, 6, 9, 0, 0),
        '_bronze_source': 'clubelo_html',
    }


def test_null_natural_key_rows_dropped():
    rows, _ = _run_sql(
        [
            _match_row(slug=None, row_seq=0),
            _match_row(slug='RealMadrid', row_seq=None),
            _match_row(slug='RealMadrid', row_seq=0),
        ],
        [
            _manifest_row(slug=None),
            _manifest_row(slug='RealMadrid'),
        ],
    )
    assert [(r['slug'], r['row_seq']) for r in rows] == [('RealMadrid', 0)]
