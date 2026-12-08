"""ClubElo Silver ``clubelo_fixture`` (#2043, epic #2040).

The production SQL (``dags/sql/silver/clubelo_fixture.sql``, Trino) is transpiled by
sqlglot to DuckDB and executed over a ``bronze.clubelo_fixture`` table typed from the
committed bronze schema snapshot (``tests/fixtures/bronze_schemas.json``).

Covers: exact column names / order / Trino types against
``configs/medallion/clubelo_silver/core_schema.yaml`` (table columns + lineage), Silver Charter
Layer A (``audit_file``) and Layer B (``audit_schema`` over a canned Trino DESCRIBE), full-row
preservation for upcoming / already-played / unlinked-away fixtures with the verbatim stake
strings ('<0.1' / '>99.9' / '0'), the NULL ``kickoff_utc`` of an already-played match and the
``has_home_slug`` / ``has_away_slug`` flags, one row per daily forecast version of the same
``game_id``, natural-key dedup (``fetched_at DESC NULLS LAST`` with the ``_ingested_at DESC`` /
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
SQL_PATH = ROOT / 'dags' / 'sql' / 'silver' / 'clubelo_fixture.sql'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'clubelo_silver' / 'core_schema.yaml'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        'audit_silver_charter_2043_fixture', AUDIT_SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
BRONZE_COLUMNS = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))[
    'tables']['bronze.clubelo_fixture']['columns']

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

RATING_DATE = date(2026, 10, 12)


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
    """One bronze.clubelo_fixture row: a fully populated upcoming fixture by default."""
    row = {
        'rating_date': RATING_DATE,
        'game_id': 90210,
        'kickoff_utc': datetime(2026, 10, 12, 18, 30, 0),
        'competition': 'ESP Primera División Round 10',
        'so_far_unit': 'Pts',
        'draw_pct': 24.0,
        'home_key': 'RealMadrid',
        'home_slug': 'RealMadrid',
        'home_tlc': 'RMA',
        'home_name': 'Real Madrid',
        'home_country': 'ESP',
        'home_rank': 1,
        'home_so_far': 28.0,
        'home_win_pct': 52.0,
        'home_stake': 'Champion',
        'home_stake_chance': '>99.9',
        'home_stake_if_win': '100',
        'home_stake_if_draw': '>99.9',
        'home_stake_if_loss': '>99.9',
        'away_key': 'Getafe',
        'away_slug': 'Getafe',
        'away_tlc': 'GET',
        'away_name': 'Getafe CF',
        'away_country': 'ESP',
        'away_rank': 15,
        'away_so_far': 11.0,
        'away_win_pct': 24.0,
        'away_stake': 'Relegation',
        'away_stake_chance': '<0.1',
        'away_stake_if_win': '0',
        'away_stake_if_draw': '0',
        'away_stake_if_loss': '0',
        'row_seq': 2,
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
        con.execute(f'CREATE TABLE bronze.clubelo_fixture ({ddl})')
        if rows:
            cols = ', '.join(f'"{c}"' for c in BRONZE_COLUMNS)
            marks = ', '.join('?' for _ in BRONZE_COLUMNS)
            con.executemany(
                f'INSERT INTO bronze.clubelo_fixture ({cols}) VALUES ({marks})',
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
    spec = SCHEMA['tables']['clubelo_fixture']
    expected = [(c['name'], c['type'].lower()) for c in spec['columns']]
    expected += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    assert [name for name, _ in trino_cols] == [name for name, _ in expected]
    assert dict(trino_cols) == dict(expected)


def test_charter_layer_a_and_layer_b_compliant():
    assert AUDIT.audit_file(SQL_PATH) == []
    _, trino_cols = _run_sql([])
    assert AUDIT.audit_schema(
        _FakeCursor(trino_cols + [('_silver_created_at', 'timestamp(6)')]),
        'clubelo_fixture') == []


# ------------------------------------------------------------------------------- values


def test_values_slug_flags_null_kickoff_and_verbatim_stakes():
    rows, _ = _run_sql([
        _row(),  # upcoming fixture: every column populated, stakes printed verbatim
        _row(  # already played when the page was built: the cell holds status, no kickoff
            game_id=90211, kickoff_utc=None, row_seq=1, home_key='Espanyol',
            home_slug='Espanyol', home_tlc='ESP', home_name='RCD Espanyol',
            home_rank=9, home_so_far=14.0, home_win_pct=45.0, away_key='Osasuna',
            away_slug='Osasuna', away_tlc='OSA', away_name='CA Osasuna', away_rank=11,
            away_so_far=13.0, away_win_pct=31.0, _batch_id='batch-002',
            _ingested_at=datetime(2026, 12, 7, 12, 30, 0),
        ),
        _row(  # unlinked away team: synthetic ~CC:Name key, no slug, no stakes
            game_id=90212, kickoff_utc=datetime(2026, 10, 12, 20, 0, 0), row_seq=3,
            competition='ENG FA Cup Round 3', so_far_unit=None, draw_pct=18.0,
            home_key='ManCity', home_slug='ManCity', home_tlc='MCI',
            home_name='Manchester City', home_country='ENG', home_rank=2,
            home_so_far=None, home_win_pct=70.0, home_stake=None,
            home_stake_chance=None, home_stake_if_win=None, home_stake_if_draw=None,
            home_stake_if_loss=None, away_key='~ENG:NonLeague', away_slug=None,
            away_tlc=None, away_name='NonLeague FC', away_country=None,
            away_rank=None, away_so_far=None, away_win_pct=12.0, away_stake=None,
            away_stake_chance=None, away_stake_if_win=None, away_stake_if_draw=None,
            away_stake_if_loss=None, _batch_id='batch-003',
            _ingested_at=datetime(2026, 12, 7, 13, 0, 0),
        ),
    ])
    assert len(rows) == 3
    assert {r['game_id']: r for r in rows} == {
        90210: {
            'rating_date': RATING_DATE,
            'game_id': 90210,
            'kickoff_utc': datetime(2026, 10, 12, 18, 30, 0),
            'competition': 'ESP Primera División Round 10',
            'so_far_unit': 'Pts',
            'draw_pct': 24.0,
            'home_key': 'RealMadrid',
            'home_slug': 'RealMadrid',
            'home_tlc': 'RMA',
            'home_name': 'Real Madrid',
            'home_country': 'ESP',
            'home_rank': 1,
            'home_so_far': 28.0,
            'home_win_pct': 52.0,
            'home_stake': 'Champion',
            'home_stake_chance': '>99.9',
            'home_stake_if_win': '100',
            'home_stake_if_draw': '>99.9',
            'home_stake_if_loss': '>99.9',
            'has_home_slug': True,
            'away_key': 'Getafe',
            'away_slug': 'Getafe',
            'away_tlc': 'GET',
            'away_name': 'Getafe CF',
            'away_country': 'ESP',
            'away_rank': 15,
            'away_so_far': 11.0,
            'away_win_pct': 24.0,
            'away_stake': 'Relegation',
            'away_stake_chance': '<0.1',
            'away_stake_if_win': '0',
            'away_stake_if_draw': '0',
            'away_stake_if_loss': '0',
            'has_away_slug': True,
            'row_seq': 2,
            'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
            'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-001',
            '_bronze_ingested_at': datetime(2026, 12, 7, 12, 0, 0),
            '_bronze_source': 'clubelo',
        },
        90211: {
            'rating_date': RATING_DATE,
            'game_id': 90211,
            'kickoff_utc': None,
            'competition': 'ESP Primera División Round 10',
            'so_far_unit': 'Pts',
            'draw_pct': 24.0,
            'home_key': 'Espanyol',
            'home_slug': 'Espanyol',
            'home_tlc': 'ESP',
            'home_name': 'RCD Espanyol',
            'home_country': 'ESP',
            'home_rank': 9,
            'home_so_far': 14.0,
            'home_win_pct': 45.0,
            'home_stake': 'Champion',
            'home_stake_chance': '>99.9',
            'home_stake_if_win': '100',
            'home_stake_if_draw': '>99.9',
            'home_stake_if_loss': '>99.9',
            'has_home_slug': True,
            'away_key': 'Osasuna',
            'away_slug': 'Osasuna',
            'away_tlc': 'OSA',
            'away_name': 'CA Osasuna',
            'away_country': 'ESP',
            'away_rank': 11,
            'away_so_far': 13.0,
            'away_win_pct': 31.0,
            'away_stake': 'Relegation',
            'away_stake_chance': '<0.1',
            'away_stake_if_win': '0',
            'away_stake_if_draw': '0',
            'away_stake_if_loss': '0',
            'has_away_slug': True,
            'row_seq': 1,
            'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
            'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-002',
            '_bronze_ingested_at': datetime(2026, 12, 7, 12, 30, 0),
            '_bronze_source': 'clubelo',
        },
        90212: {
            'rating_date': RATING_DATE,
            'game_id': 90212,
            'kickoff_utc': datetime(2026, 10, 12, 20, 0, 0),
            'competition': 'ENG FA Cup Round 3',
            'so_far_unit': None,
            'draw_pct': 18.0,
            'home_key': 'ManCity',
            'home_slug': 'ManCity',
            'home_tlc': 'MCI',
            'home_name': 'Manchester City',
            'home_country': 'ENG',
            'home_rank': 2,
            'home_so_far': None,
            'home_win_pct': 70.0,
            'home_stake': None,
            'home_stake_chance': None,
            'home_stake_if_win': None,
            'home_stake_if_draw': None,
            'home_stake_if_loss': None,
            'has_home_slug': True,
            'away_key': '~ENG:NonLeague',
            'away_slug': None,
            'away_tlc': None,
            'away_name': 'NonLeague FC',
            'away_country': None,
            'away_rank': None,
            'away_so_far': None,
            'away_win_pct': 12.0,
            'away_stake': None,
            'away_stake_chance': None,
            'away_stake_if_win': None,
            'away_stake_if_draw': None,
            'away_stake_if_loss': None,
            'has_away_slug': False,
            'row_seq': 3,
            'page_created_at': datetime(2026, 12, 7, 10, 30, 0),
            'fetched_at': datetime(2026, 12, 7, 11, 0, 0),
            'model_version': 'web-2026',
            '_bronze_batch_id': 'batch-003',
            '_bronze_ingested_at': datetime(2026, 12, 7, 13, 0, 0),
            '_bronze_source': 'clubelo',
        },
    }


# ------------------------------------------------------------------------------- grain rules


def test_multiple_rating_dates_preserved_for_same_game_id():
    rows, _ = _run_sql([
        _row(rating_date=date(2026, 10, 11), draw_pct=23.0, home_win_pct=53.0,
             away_win_pct=24.0, _batch_id='batch-001'),
        _row(rating_date=date(2026, 10, 12), draw_pct=24.0, home_win_pct=52.0,
             away_win_pct=24.0, _batch_id='batch-002'),
    ])
    # Both daily forecast versions of the same game are kept — one row per capture date,
    # each retaining its own forecast probabilities and batch lineage.
    assert len(rows) == 2
    by_date = {r['rating_date']: r for r in rows}
    assert set(by_date) == {date(2026, 10, 11), date(2026, 10, 12)}
    assert (
        by_date[date(2026, 10, 11)]['home_win_pct'],
        by_date[date(2026, 10, 11)]['draw_pct'],
        by_date[date(2026, 10, 11)]['away_win_pct'],
        by_date[date(2026, 10, 11)]['_bronze_batch_id'],
    ) == (53.0, 23.0, 24.0, 'batch-001')
    assert (
        by_date[date(2026, 10, 12)]['home_win_pct'],
        by_date[date(2026, 10, 12)]['draw_pct'],
        by_date[date(2026, 10, 12)]['away_win_pct'],
        by_date[date(2026, 10, 12)]['_bronze_batch_id'],
    ) == (52.0, 24.0, 24.0, 'batch-002')


def test_dedup_ordering_chain():
    # Same (rating_date, game_id): the newer fetched_at wins.
    rows, _ = _run_sql([
        _row(fetched_at=datetime(2026, 12, 6, 11, 0, 0), _batch_id='batch-900',
             home_win_pct=50.0),
        _row(fetched_at=datetime(2026, 12, 7, 11, 0, 0), _batch_id='batch-100',
             home_win_pct=52.0),
    ])
    assert len(rows) == 1
    assert rows[0]['home_win_pct'] == 52.0
    assert rows[0]['_bronze_batch_id'] == 'batch-100'

    # A NULL fetched_at sorts last, losing to any non-NULL value even with a newer
    # _ingested_at and a greater _batch_id.
    rows, _ = _run_sql([
        _row(fetched_at=None, _batch_id='batch-900', home_win_pct=51.0,
             _ingested_at=datetime(2026, 12, 8, 12, 0, 0)),
        _row(fetched_at=datetime(2026, 12, 7, 11, 0, 0), _batch_id='batch-100',
             home_win_pct=52.0, _ingested_at=datetime(2026, 12, 6, 12, 0, 0)),
    ])
    assert len(rows) == 1
    assert rows[0]['home_win_pct'] == 52.0
    assert rows[0]['_bronze_batch_id'] == 'batch-100'

    # Equal fetched_at: the newer _ingested_at row wins, lineage and all.
    rows, _ = _run_sql([
        _row(home_win_pct=50.0, _batch_id='batch-100', _source='src-old',
             _ingested_at=datetime(2026, 12, 6, 12, 0, 0)),
        _row(home_win_pct=52.0, _batch_id='batch-050', _source='src-new',
             _ingested_at=datetime(2026, 12, 7, 12, 0, 0)),
    ])
    assert len(rows) == 1
    assert rows[0]['home_win_pct'] == 52.0
    assert rows[0]['_bronze_batch_id'] == 'batch-050'
    assert rows[0]['_bronze_ingested_at'] == datetime(2026, 12, 7, 12, 0, 0)
    assert rows[0]['_bronze_source'] == 'src-new'

    # Equal fetched_at and _ingested_at: the greater _batch_id wins.
    rows, _ = _run_sql([
        _row(home_win_pct=50.0, _batch_id='batch-100', row_seq=7),
        _row(home_win_pct=52.0, _batch_id='batch-200', row_seq=7),
    ])
    assert len(rows) == 1
    assert rows[0]['home_win_pct'] == 52.0
    assert rows[0]['_bronze_batch_id'] == 'batch-200'

    # Full tie down to row_seq: the greater row_seq wins deterministically.
    rows, _ = _run_sql([
        _row(row_seq=3, home_win_pct=50.0),
        _row(row_seq=9, home_win_pct=52.0),
    ])
    assert len(rows) == 1
    assert rows[0]['row_seq'] == 9
    assert rows[0]['home_win_pct'] == 52.0


def test_null_natural_key_rows_dropped():
    rows, _ = _run_sql([
        _row(game_id=101, rating_date=None),
        _row(game_id=None),
        _row(game_id=303),
    ])
    assert [(r['rating_date'], r['game_id']) for r in rows] == [(RATING_DATE, 303)]
