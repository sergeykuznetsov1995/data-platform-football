"""Execute daily DQ SQL against producer schemas, with offline DuckDB data.

SQLGlot translates Trino expressions. Iceberg versions are removed only in
this adapter: these tests validate columns and counter semantics, not runtime
Iceberg time travel or production acceptance.
"""
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path

import duckdb
import pytest
import sqlglot
from sqlglot import exp

from dags.scripts import run_transfermarkt_discovery as discovery
from scrapers.transfermarkt.parsing import SQUAD_CONTEXT_FIELDS
from datetime import date, datetime, timezone
import hashlib
import json
from types import SimpleNamespace

import pandas as pd

KEYS = {
    'transfermarkt_squad_memberships': ('competition_id', 'edition_id', 'club_id', 'player_id'),
    'transfermarkt_market_value_points': ('player_id', 'mv_date'),
    'transfermarkt_transfer_events': ('transfer_id',),
    'transfermarkt_coach_stints': ('club_id', 'coach_id', 'appointed_date', 'left_date'),
}


def fact_key(table, row):
    def _cell(value):
        if pd.isna(value):
            return None
        if isinstance(value, (date, datetime)):
            return value.isoformat()
        return str(value)

    values = [
        None
        if pd.isna(row[key])
        else pd.Timestamp(row[key]).date().isoformat()
        if key in {'mv_date', 'appointed_date', 'left_date'}
        else _cell(row[key])
        for key in KEYS[table]
    ]
    encoded = json.dumps(values, separators=(',', ':'))
    return hashlib.sha256(encoded.encode()).hexdigest(), encoded


from utils import transfermarkt_bronze_dq as bronze
current = SimpleNamespace(CHECKS_TABLE='iceberg.ops.transfermarkt_current_checks_v1')
from utils import transfermarkt_daily_dq as daily

NOW = datetime(2026, 10, 12, 10, tzinfo=timezone.utc)
CLOCK = NOW.replace(tzinfo=None)
_METADATA_COLUMNS = ['_source', '_entity_type', '_ingested_at', '_batch_id']
_SCOPE_LINEAGE_COLUMNS = [
    'source_competition_id', 'source_edition_id', 'source_url', 'source_body_hash',
    'fetched_at', 'parser_revision', 'schema_revision', 'cycle_id', 'scope_id',
]
SCHEMAS = {
    'competitions': discovery.COMPETITION_COLUMNS,
    'competition_editions': discovery.EDITION_COLUMNS,
    'squad_memberships': [
        'competition_id', 'edition_id', 'league', 'season', 'club_id', 'club_slug',
        'club_name', 'player_id', 'player_slug', 'player_name', 'observed_at',
        *_SCOPE_LINEAGE_COLUMNS, *SQUAD_CONTEXT_FIELDS, *_METADATA_COLUMNS,
    ],
    'player_attribute_observations': [
        'player_id', 'player_slug', 'name', 'position', 'dob', 'age', 'height_cm',
        'foot', 'nationality', 'contract_until', 'market_value_eur', 'league',
        'season', 'competition_id', 'edition_id', 'club_id', 'club_name',
        'observed_at', *_SCOPE_LINEAGE_COLUMNS, *_METADATA_COLUMNS,
    ],
    'player_contract_observations': [
        'competition_id', 'edition_id', 'team_id', 'team_name', 'player_id',
        'contract_until', 'observed_at', 'applicability_status', 'source_url',
        'source_body_hash', 'fetched_at', 'parser_revision', 'schema_revision',
        'cycle_id', 'scope_id', *_METADATA_COLUMNS,
    ],
    'market_value_points': [
        'player_id', 'mv_date', 'value_eur', 'club_name', 'age', 'mv_raw',
        'is_value_removed', 'club_id', 'mv_last_change',
        *_SCOPE_LINEAGE_COLUMNS, *_METADATA_COLUMNS,
    ],
    'transfer_events': [
        'transfer_id', 'player_id', 'transfer_date', 'event_season',
        'from_club_id', 'from_club_name', 'to_club_id', 'to_club_name',
        'fee_text', 'fee_eur', 'market_value_eur', 'is_upcoming',
        'from_is_special', 'to_is_special', 'from_country_flag', 'to_country_flag',
        'from_country_id', 'to_country_id', 'is_loan_end',
        *_SCOPE_LINEAGE_COLUMNS, *_METADATA_COLUMNS,
    ],
    'coach_profiles': [
        'coach_id', 'coach_slug', 'name', 'dob', 'nationality',
        *_SCOPE_LINEAGE_COLUMNS, *_METADATA_COLUMNS,
    ],
    'coach_stints': [
        'club_id', 'club_name', 'coach_id', 'coach_slug', 'name', 'role',
        'appointed_date', 'left_date', *_SCOPE_LINEAGE_COLUMNS, *_METADATA_COLUMNS,
    ],
}
DATE_COLUMNS = {'dob', 'mv_date', 'transfer_date', 'start_date', 'end_date',
                'contract_until', 'appointed_date', 'left_date'}
CLOCK_COLUMNS = {'fetched_at', '_ingested_at', 'observed_at', 'discovered_at', 'first_seen_at'}
NUMBER_COLUMNS = {'age', 'height_cm', 'value_eur', 'fee_eur', 'market_value_eur', 'participant_count'}
BOOL_COLUMNS = {'active', 'current', 'is_upcoming'}


def _type(column):
    if column in CLOCK_COLUMNS:
        return 'TIMESTAMP'
    if column in DATE_COLUMNS:
        return 'DATE'
    if column in NUMBER_COLUMNS:
        return 'BIGINT'
    if column in BOOL_COLUMNS:
        return 'BOOLEAN'
    return 'VARCHAR'


def _table(entity):
    return f'iceberg.bronze.transfermarkt_{entity}'


def _row(entity, suffix='1', **overrides):
    values = {}
    for column in SCHEMAS[entity]:
        kind = _type(column)
        values[column] = (CLOCK if kind == 'TIMESTAMP' else date(2026, 10, 1)
                          if kind == 'DATE' else 100 if kind == 'BIGINT'
                          else True if kind == 'BOOLEAN' else 'known')
    for column in ('player_id', 'club_id', 'coach_id', 'transfer_id'):
        if column in values:
            values[column] = suffix
    values.update(competition_id='GB1') if 'competition_id' in values else None
    values.update(edition_id='2026') if 'edition_id' in values else None
    values.update(source_competition_id='GB1') if 'source_competition_id' in values else None
    values.update(source_edition_id='2026') if 'source_edition_id' in values else None
    if 'applicability_status' in values:
        values['applicability_status'] = 'ok'
    if 'mv_raw' in values:
        values['mv_raw'] = '€100'
    if 'fee_text' in values:
        values['fee_text'] = '€100'
    values.update(overrides)
    return values


def _insert(conn, entity, row):
    columns = list(row)
    conn.execute(f'INSERT INTO {_table(entity)} (' + ', '.join(f'"{column}"' for column in columns)
                 + ') VALUES (' + ', '.join('?' for _ in columns) + ')', list(row.values()))


class SqlCursor:
    def __init__(self, conn):
        self.conn = conn
        self.sql = []

    def execute(self, sql):
        self.sql.append(sql)
        expression = sqlglot.parse_one(sql, read='trino')
        for table in expression.find_all(exp.Table):
            table.set('version', None)
            if table.db == 'information_schema':
                table.set('catalog', None)
        self.result = self.conn.execute(expression.sql(dialect='duckdb'))

    def fetchall(self):
        return self.result.fetchall()


@pytest.fixture
def warehouse():
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS iceberg")
    conn.execute('CREATE SCHEMA iceberg.bronze')
    conn.execute('CREATE SCHEMA iceberg.ops')
    for entity, columns in SCHEMAS.items():
        conn.execute(f'CREATE TABLE {_table(entity)} (' + ', '.join(f'"{column}" {_type(column)}' for column in columns) + ')')
    conn.execute(f'CREATE TABLE {daily.FIRST_SEEN_REGISTRY} (table_name VARCHAR, key_hash VARCHAR, key_json VARCHAR, first_seen_at TIMESTAMP)')
    conn.execute(f'CREATE TABLE {bronze.SCOPE_MANIFEST_TABLE} (competition_id VARCHAR, edition_id VARCHAR, child_cycle_id VARCHAR, status VARCHAR, committed_at TIMESTAMP, entity_manifest_json VARCHAR, scope_id VARCHAR)')
    conn.execute(f'''CREATE TABLE {current.CHECKS_TABLE} (
        scope_id VARCHAR, check_kind VARCHAR, cycle_id VARCHAR, registry_snapshot_id VARCHAR,
        denominator_hash VARCHAR, checked_at TIMESTAMP, status VARCHAR, result VARCHAR,
        raw_capture_ids_json VARCHAR, expected_ids BIGINT, observed_ids BIGINT,
        edition_fingerprint VARCHAR, denominator_definition_hash VARCHAR)''')
    try:
        yield conn
    finally:
        conn.close()


def _frozen(conn, *, registry=False):
    pins = {table: 123 for table in bronze.NATIVE_BRONZE_KEYS}
    pins[bronze.SCOPE_MANIFEST_TABLE] = 123
    pins[current.CHECKS_TABLE] = 123
    if registry:
        pins[daily.FIRST_SEEN_REGISTRY] = 123
    return daily._PinnedCursor(SqlCursor(conn), pins), pins


@pytest.mark.parametrize('entity', tuple(SCHEMAS))
def test_all_nine_field_queries_execute_on_actual_producer_schemas(warehouse, entity):
    conn = warehouse
    old = CLOCK - timedelta(days=1)
    _insert(conn, entity, _row(entity, 'old', fetched_at=old, _ingested_at=old))
    _insert(conn, entity, _row(entity, 'bad', fetched_at=old, source_url=None))
    _insert(conn, entity, _row(entity, 'new'))
    _insert(conn, entity, _row(entity, 'clockless', fetched_at=None, _ingested_at=None))
    cur, _ = _frozen(conn)
    cur.execute(daily.build_field_metrics_sql(entity, NOW))
    counts = cur.fetchall()[0]
    assert counts[:6] == (4, 0, 2, 2, 1, 1)
    assert len(counts) == 6 + 3 * len(daily.FIELDS[entity])
    for index, _field in enumerate(daily.FIELDS[entity]):
        assert counts[6 + 3 * index:9 + 3 * index] == (4, 4, 0)


def test_legacy_scope_unknown_is_separate_and_missing_lineage_is_only_new(warehouse):
    entity = 'squad_memberships'
    old = CLOCK - timedelta(days=1)
    _insert(warehouse, entity, _row(entity, 'legacy', competition_id=None, edition_id=None,
                                   fetched_at=old, _ingested_at=old))
    _insert(warehouse, entity, _row(entity, 'old', fetched_at=old, _ingested_at=old, source_url=None))
    _insert(warehouse, entity, _row(entity, 'new', source_body_hash=None))
    cur, _ = _frozen(warehouse)
    cur.execute(daily.build_field_metrics_sql(entity, NOW))
    assert cur.fetchall()[0][:6] == (3, 1, 1, 1, 1, 0)


@pytest.mark.parametrize('entity', tuple(SCHEMAS))
@pytest.mark.parametrize('missing', ['first', 'all'])
def test_fresh_missing_scope_is_new_and_has_null_lineage(warehouse, entity, missing):
    columns = ('competition_id',) if entity == 'competitions' else bronze._entity_scope_columns(_table(entity))
    absent = {column: None for column in (columns[:1] if missing == 'first' else columns)}
    old = CLOCK - timedelta(days=1)
    _insert(warehouse, entity, _row(entity, 'old-unknown', **absent, fetched_at=old, _ingested_at=old))
    # All common metadata are valid. Missing scope provenance alone is a violation.
    _insert(warehouse, entity, _row(entity, 'fresh-unknown', **absent))
    cur, _ = _frozen(warehouse)
    cur.execute(daily.build_field_metrics_sql(entity, NOW))
    assert cur.fetchall()[0][:6] == (2, 1, 0, 1, 1, 0)


def test_contract_applicability_and_placeholder_zero_execute(warehouse):
    _insert(warehouse, 'player_contract_observations', _row('player_contract_observations', '1'))
    _insert(warehouse, 'player_contract_observations', _row('player_contract_observations', '2', applicability_status='not_applicable', contract_until=None))
    for value, raw in ((0, '?'), (0, '€0'), (None, '-'), (100, '€100')):
        _insert(warehouse, 'market_value_points', _row('market_value_points', str(raw), value_eur=value, mv_raw=raw))
    for fee, text in ((0, 'free transfer'), (0, '-'), (None, '?'), (100, '€100')):
        _insert(warehouse, 'transfer_events', _row('transfer_events', str(text), fee_eur=fee, fee_text=text))
    cur, _ = _frozen(warehouse)
    cur.execute(daily.build_field_metrics_sql('player_contract_observations', NOW))
    row = cur.fetchall()[0]
    assert row[6:] == (1, 1, 1, 1, 1, 1, 1, 1, 1)
    cur.execute(daily.build_field_metrics_sql('market_value_points', NOW))
    assert cur.fetchall()[0][-3:] == (2, 2, 2)
    cur.execute(daily.build_field_metrics_sql('transfer_events', NOW))
    assert cur.fetchall()[0][-3:] == (2, 2, 2)
    cur.execute(daily.build_placeholder_zero_sql())
    assert cur.fetchall()[0] == (1, 1)


def test_route_counts_use_latest_outcome_and_keep_unknown(warehouse):
    for edition, committed, status in [('one', CLOCK - timedelta(days=1), 'authoritative_empty'),
                                       ('one', CLOCK, 'ok'), ('two', CLOCK, 'authoritative_empty'),
                                       ('three', CLOCK, None)]:
        payload = json.dumps({'dq_evidence': {'scope_capture': {'listing_status': status}}})
        warehouse.execute(f'INSERT INTO {bronze.SCOPE_MANIFEST_TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)',
                          ['FAC', edition, f'{edition}-{committed}', 'complete', committed, payload,
                           f'FAC:{edition}'])
    cur, _ = _frozen(warehouse)
    cur.execute(daily.build_empty_routes_sql({'FAC': 'pokal'}))
    assert cur.fetchall() == [('pokal', 3, 1, 1)]


def _insert_current_check(conn, scope_id, cycle_id, checked_at, status, expected_ids,
                          *, observed_ids=None, result='checked'):
    conn.execute(f'INSERT INTO {current.CHECKS_TABLE} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)', [
        scope_id, 'listing', cycle_id, 'registry', 'd' * 64, checked_at, status, result,
        '["raw"]', expected_ids, expected_ids if observed_ids is None else observed_ids, None, None,
    ])


def test_current_route_outcomes_execute_with_latest_complete_evidence(warehouse):
    for edition in ('one', 'two', 'three', 'four'):
        status = 'authoritative_empty' if edition in {'one', 'two'} else 'ok'
        payload = json.dumps({'dq_evidence': {'scope_capture': {'listing_status': status}}})
        warehouse.execute(f'INSERT INTO {bronze.SCOPE_MANIFEST_TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)', [
            'FAC', edition, f'manifest-{edition}', 'complete', CLOCK - timedelta(days=1), payload,
            f'FAC:{edition}',
        ])
    _insert_current_check(warehouse, 'FAC:one', 'current-ok', CLOCK, 'complete', 2)
    _insert_current_check(warehouse, 'FAC:two', 'current-failed', CLOCK, 'failed', 2)
    _insert_current_check(warehouse, 'FAC:three', 'current-unknown', CLOCK, 'complete', 0)
    _insert_current_check(warehouse, 'FAC:four', 'current-empty', CLOCK, 'complete', 0,
                          result='tmapi+teilnehmer authoritative empty')
    cur, _ = _frozen(warehouse)
    cur.execute(daily.build_empty_routes_sql({'FAC': 'pokal'}))
    assert cur.fetchall() == [('pokal', 4, 2, 1)]


def test_first_seen_completeness_and_invariance_execute_with_nullable_key(warehouse):
    for table in KEYS:
        entity = table.removeprefix('transfermarkt_')
        warehouse.execute(f'ALTER TABLE {_table(entity)} ADD COLUMN first_seen_at TIMESTAMP')
        rows = [
            _row(entity, 'null', first_seen_at=None),
            _row(entity, 'drift', first_seen_at=CLOCK + timedelta(seconds=1)),
            _row(entity, 'old-drift', _ingested_at=CLOCK - timedelta(days=1),
                 fetched_at=CLOCK - timedelta(days=1), first_seen_at=CLOCK + timedelta(seconds=1)),
        ]
        for row in rows:
            if entity == 'coach_stints':
                row['left_date'] = None
            _insert(warehouse, entity, row)
            key_hash, key_json = fact_key(table, row)
            warehouse.execute(f'INSERT INTO {daily.FIRST_SEEN_REGISTRY} VALUES (?, ?, ?, ?)',
                              [table, key_hash, key_json, CLOCK])
    cur, pins = _frozen(warehouse, registry=True)
    metrics, checks = daily.collect_first_seen_metrics(cur, NOW, pins)
    assert len(metrics) == 4
    assert all(item['new_rows'] == 2 and item['null_new_rows'] == 1
               and item['registry_mismatches'] == 2 and item['status'] == 'RED'
               for item in metrics.values())
    assert all(not item.passed for item in checks)


@pytest.mark.parametrize('table,keys', KEYS.items())
def test_first_seen_invariance_joins_on_plain_equalities(table, keys):
    """#1971: IS NOT DISTINCT FROM over JSON extracts planned a nested loop."""
    sql = daily.build_first_seen_invariance_sql(table, keys, 'iceberg.bronze.' + table)
    join = sqlglot.parse_one(sql, read='trino').find(exp.Join)
    on = join.args['on']
    assert not list(on.find_all(exp.NullSafeEQ, exp.JSONExtractScalar))
    conditions = list(on.flatten()) if isinstance(on, exp.And) else [on]
    assert len(conditions) == len(keys)
    assert all(isinstance(item, exp.EQ) and all(isinstance(side, exp.Coalesce) for side in item.args.values())
               for item in conditions)
    registry = join.this.this
    assert registry.find(exp.Where).sql(dialect='trino') == f"WHERE table_name = '{table}'"


def test_missing_first_seen_schema_executes_and_stays_unknown(warehouse):
    cur, pins = _frozen(warehouse)
    metrics, checks = daily.collect_first_seen_metrics(cur, NOW, pins)
    assert not checks
    assert all(item['status'] == 'UNKNOWN' and item['null_new_rows'] is None
               for item in metrics.values())


@pytest.mark.parametrize('empty_count,expected_red', [(1, False), (2, True)])
def test_full_daily_metrics_execute_for_all_nine_and_real_pokal_threshold(warehouse, empty_count, expected_red):
    for entity in SCHEMAS:
        _insert(warehouse, entity, _row(entity))
    for index in range(20):
        status = 'authoritative_empty' if index < empty_count else 'ok'
        payload = json.dumps({'dq_evidence': {'scope_capture': {'listing_status': status}}})
        warehouse.execute(f'INSERT INTO {bronze.SCOPE_MANIFEST_TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)',
                          ['FAC', str(index), str(index), 'complete', CLOCK, payload, f'FAC:{index}'])
    cur, _ = _frozen(warehouse)
    metrics, checks = daily.collect_daily_metrics(cur, NOW, {'FAC': 'pokal'})
    assert set(metrics['fields']) == set(SCHEMAS)
    assert set(metrics['cohorts']) == set(SCHEMAS)
    assert all(item['after_cutoff'] == 1 and item['lineage_null_after_cutoff'] == 0
               for item in metrics['cohorts'].values())
    route = metrics['empty_by_route']['pokal']
    assert route['ratio'] == empty_count / 20
    check = next(item for item in checks if item.kind == 'daily_empty_route')
    assert check.passed is not expected_red
    assert all(item.passed for item in checks if item.kind != 'daily_empty_route')
