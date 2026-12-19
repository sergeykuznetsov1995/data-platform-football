"""Offline acceptance for TM committing boundaries and physical capture refs."""
from datetime import date, datetime, timezone
import json
import multiprocessing
import sqlite3
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from scrapers.base.trino_manager import TrinoAmbiguousWriteError
from scrapers.transfermarkt import native_writer, writer
from scrapers.transfermarkt.write_intents import save_intent, pending_intents, unpack_frames, finish_intent
from dags.scripts import run_transfermarkt_scraper as run
from dags.utils import transfermarkt_bronze_dq as dq

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def isolated_paths(monkeypatch, tmp_path):
    monkeypatch.setenv('TM_WRITER_LOCK_PATH', str(tmp_path / 'writer.lock'))
    monkeypatch.setenv('TM_WRITE_INTENT_DIR', str(tmp_path / 'intents'))
    monkeypatch.delenv('TM_WRITER_LOCK_SHARED_FILE_ID', raising=False)


class Conflict(RuntimeError):
    error_name = 'ICEBERG_COMMIT_ERROR'


def _commit_worker(database, first):
    conn = sqlite3.connect(database)
    attempts = 0
    def operation():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise Conflict('injected optimistic commit conflict')
        conn.execute('BEGIN IMMEDIATE')
        for player in [first, 'shared']:
            conn.execute('INSERT INTO careers VALUES (?, ?) ON CONFLICT(player_id) DO UPDATE SET value=excluded.value', (player, first))
        conn.commit()
    writer._execute_committing(operation)
    conn.close()


def test_two_processes_commit_same_table_retry_without_duplicates_or_lost_updates(tmp_path):
    database = tmp_path / 'warehouse.db'
    conn = sqlite3.connect(database)
    conn.execute('CREATE TABLE careers(player_id TEXT PRIMARY KEY, value TEXT)')
    conn.commit()
    ctx = multiprocessing.get_context('fork')
    processes = [ctx.Process(target=_commit_worker, args=(str(database), str(i))) for i in (1, 2)]
    for process in processes:
        process.start()
    for process in processes:
        process.join(timeout=10)
        assert process.exitcode == 0
    rows = dict(conn.execute('SELECT * FROM careers'))
    assert rows['1'] == '1' and rows['2'] == '2'
    assert rows['shared'] in {'1', '2'} and len(rows) == 3
    conn.close()


def test_committing_retries_poll_failure_drains_before_return_and_bounds_retry(monkeypatch):
    cursor = MagicMock()
    cursor.fetchall.side_effect = [Conflict('first poll conflict'), []]
    monkeypatch.setattr(writer.time, 'sleep', lambda _: None)
    writer.execute_statement(cursor, 'MERGE INTO iceberg.ops.tm t USING x ON true WHEN MATCHED THEN DELETE')
    assert cursor.execute.call_count == cursor.fetchall.call_count == 2
    cursor.reset_mock()
    cursor.fetchall.side_effect = Conflict('persistent conflict')
    with pytest.raises(Conflict):
        writer.execute_statement(cursor, 'DELETE FROM iceberg.bronze.transfermarkt_transfers WHERE player_id = ?', ('1',))
    assert cursor.execute.call_count == 4


def test_unrelated_sql_failure_is_not_retried(monkeypatch):
    cursor = MagicMock()
    cursor.fetchall.side_effect = RuntimeError('invalid metadata')
    with pytest.raises(RuntimeError, match='invalid metadata'):
        writer.execute_statement(cursor, 'MERGE INTO iceberg.ops.tm t USING x ON true WHEN MATCHED THEN DELETE')
    assert cursor.execute.call_count == 1


def _offline_sql_py_writer(tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

    warehouse = tmp_path / 'warehouse'
    warehouse.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog(
        'test_tm_safety',
        **{
            'uri': f"sqlite:///{tmp_path / 'catalog.db'}",
            'warehouse': f'file://{warehouse}',
        },
    )
    return PyIcebergBronzeWriter(catalog_factory=lambda: catalog)


@pytest.mark.parametrize('table', sorted(writer.CAREER_TABLES))
def test_all_four_career_replacements_use_pyiceberg_replace_scope(table, tmp_path, monkeypatch):
    import trino.dbapi

    monkeypatch.setattr(
        trino.dbapi,
        'connect',
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError('Trino connect forbidden')),
    )
    py_writer = _offline_sql_py_writer(tmp_path)
    tm_writer = writer.TransfermarktIcebergWriter(pyiceberg_writer=py_writer)

    seed = pd.DataFrame({
        'player_id': ['1', '2'],
        'mv_date': [date(2025, 1, 1), date(2025, 1, 1)],
        'transfer_id': ['t1', 't2'],
        'value': [5, 7],
    })
    tm_writer.write_dataframe(seed, database='bronze', table=table)

    replacement = pd.DataFrame({
        'player_id': ['1'],
        'mv_date': [date(2025, 1, 1)],
        'transfer_id': ['t1'],
        'value': [9],
    })
    assert (
        tm_writer.write_dataframe(
            replacement,
            database='bronze',
            table=table,
            delete_filter="player_id = '1'",
        )
        == f'iceberg.bronze.{table}'
    )
    rows = sorted(
        py_writer.scan_table('bronze', table).to_pylist(),
        key=lambda row: row['player_id'],
    )
    assert [(row['player_id'], row['value']) for row in rows] == [
        ('1', 9),
        ('2', 7),
    ]


def test_parsed_intent_preserves_types_lineage_original_time_after_49_hours():
    old = datetime(2026, 10, 1, tzinfo=timezone.utc)
    frame = pd.DataFrame({'player_id': ['1'], 'mv_date': [date(2025, 1, 1)], 'fetched_at': [old], '_batch_id': ['original']})
    path = save_intent({'scope': 'GB1/2025'}, {'market_value_points': frame}, original_cycle='first')
    matches = pending_intents({'scope': 'GB1/2025'})
    restored = unpack_frames(matches[0][1]['frames'])['market_value_points']
    pd.testing.assert_frame_equal(frame, restored)
    assert matches[0][1]['evidence']['original_cycle'] == 'first'
    finish_intent(path)
    assert pending_intents({'scope': 'GB1/2025'}) == []


def test_corrupt_intent_fails_closed_without_recovery():
    path = save_intent({'scope': 'x'}, {'frame': pd.DataFrame({'x': [1]})})
    path.write_text(path.read_text().replace('"x":[', '"bad":[', 1) + ' ')
    with pytest.raises(RuntimeError, match='checksum'):
        pending_intents({'scope': 'x'})


def test_stale_capture_refuses_bundle_before_first_save(tmp_path):
    spec = run.ENTITY_SPECS[run.ENTITY_MV_HISTORY]
    py_writer = _offline_sql_py_writer(tmp_path)
    tm_writer = writer.TransfermarktIcebergWriter(pyiceberg_writer=py_writer)
    newer = pd.DataFrame({
        'player_id': ['1'],
        'mv_date': [date(2026, 10, 2)],
        'fetched_at': [datetime(2026, 10, 2, tzinfo=timezone.utc)],
        '_ingested_at': [datetime(2026, 10, 2)],
    })
    tm_writer.write_dataframe(
        newer,
        database='bronze',
        table='transfermarkt_market_value_points',
    )

    frame = pd.DataFrame({
        'player_id': ['1'],
        'mv_date': [date(2026, 10, 1)],
        'fetched_at': [datetime(2026, 10, 1, tzinfo=timezone.utc)],
        '_ingested_at': [datetime(2026, 10, 1)],
    })
    scraper = MagicMock()
    scraper._tm_career_intent_path = None
    scraper._iceberg_writer = tm_writer
    scraper._build_partition_delete_filter.return_value = "player_id = '1'"
    with pytest.raises(writer.StaleTransfermarktWrite):
        run._save_frames(scraper, spec, {'market_value_points': frame, 'legacy_market_value_history': frame}, False, {'outputs': {}, 'tables': []})
    scraper.save_to_iceberg.assert_not_called()


def test_dq_detects_physical_keys_across_batches_and_latest_reference_loss():
    assert set(dq.CAREER_WRITE_TABLE_KEYS) == {'iceberg.bronze.transfermarkt_market_value_points',
                                               'iceberg.bronze.transfermarkt_transfer_events'}
    for table in dq.CAREER_WRITE_TABLE_KEYS:
        sql = dq.build_career_write_duplicates_sql(table)
        assert 'HAVING COUNT(*) > 1' in sql and '_batch_id' not in sql
    loss = dq.build_career_write_loss_sql('iceberg.bronze.transfermarkt_market_value_points')
    assert 'latest_refs' in loss and 'ORDER BY capture_clock DESC' in loss
    assert 'CASE WHEN r.expected_rows = 0 THEN COALESCE(total.actual_rows, 0)' in loss
    assert 'empty_receipt.last_success_at >= r.capture_clock' in loss


def test_shared_maintenance_preserves_tm_original_snapshots_and_other_thresholds(monkeypatch):
    from utils import maintenance_tasks as maintenance
    conn = MagicMock()
    monkeypatch.setattr(writer, 'shared_writer_lock_ready', lambda: True)
    monkeypatch.setattr(maintenance, '_fetch_scalar', lambda _conn, _sql: 0 if 'snapshot_anchors' in _sql else 3)
    execute = MagicMock()
    monkeypatch.setattr(maintenance, '_exec_alter', execute)
    protected = maintenance._maintain_one(conn, 'iceberg."bronze"."transfermarkt_market_value_points"', '30d')
    assert protected['retention_skipped'] and protected['protected_receipt_count'] == 3
    execute.assert_not_called()
    maintenance._maintain_one(conn, 'iceberg.bronze.other_source', '30d')
    assert execute.call_count == 2
    assert all("retention_threshold => '30d'" in call.args[1] for call in execute.call_args_list)


def test_tm_bounded_compaction_retries_commit_conflict(monkeypatch):
    from utils import maintenance_tasks as maintenance
    monkeypatch.setattr(writer, 'shared_writer_lock_ready', lambda: True)
    cursor = MagicMock()
    cursor.fetchall.side_effect = [Conflict('poll conflict'), []]
    conn = MagicMock()
    conn.cursor.return_value = cursor
    monkeypatch.setattr(writer.time, 'sleep', lambda _: None)
    maintenance._exec_alter(conn, '''ALTER TABLE iceberg."bronze"."transfermarkt_transfer_events" EXECUTE optimize(file_size_threshold => '64MB') WHERE "$path" IN ('s3://bounded/file.parquet')''')
    assert cursor.execute.call_count == 2


def test_shared_maintenance_skips_tm_without_real_shared_host_lock(monkeypatch):
    from utils import maintenance_tasks as maintenance
    conn = MagicMock()
    result = maintenance._maintain_one(conn, 'iceberg.bronze.transfermarkt_transfer_events', '30d')
    assert result['retention_skipped'] and result['reason'] == 'shared_tm_writer_lock_required'
    result = maintenance._exec_alter(conn, 'ALTER TABLE iceberg.bronze.transfermarkt_transfer_events EXECUTE optimize')
    assert result['maintenance_skipped']
    conn.cursor.assert_not_called()


def test_shared_maintenance_skips_tm_when_writer_module_absent(monkeypatch):
    """Trees without the TM scraper stack (shared scheduler, P0 15.11) skip
    TM-protected maintenance instead of failing the weekly sweep."""
    import sys

    from utils import maintenance_tasks as maintenance

    # Importing a module mapped to None raises ImportError in `from ... import`.
    monkeypatch.setitem(sys.modules, 'scrapers.transfermarkt.writer', None)
    conn = MagicMock()
    result = maintenance._maintain_one(conn, 'iceberg.bronze.transfermarkt_transfer_events', '30d')
    assert result['retention_skipped'] and result['reason'] == 'shared_tm_writer_lock_required'
    result = maintenance._exec_alter(conn, 'ALTER TABLE iceberg.bronze.transfermarkt_transfer_events EXECUTE optimize')
    assert result['maintenance_skipped']
    conn.cursor.assert_not_called()


def test_shared_lock_contract_checks_file_identity_and_rejects_other_volume(monkeypatch, tmp_path):
    path = tmp_path / 'shared.lock'
    path.touch()
    stat = path.stat()
    monkeypatch.setenv('TM_WRITER_LOCK_PATH', str(path))
    assert not writer.shared_writer_lock_ready()
    monkeypatch.setenv('TM_WRITER_LOCK_SHARED_FILE_ID', f'{stat.st_dev}:{stat.st_ino}')
    assert writer.shared_writer_lock_ready()
    other = tmp_path / 'different-volume.lock'
    other.touch()
    monkeypatch.setenv('TM_WRITER_LOCK_PATH', str(other))
    with pytest.raises(RuntimeError, match='approved shared host file'):
        writer.shared_writer_lock_ready()


def test_committing_cursor_preserves_affected_rows_for_native_cas():
    from utils.transfermarkt_native_v2 import _drain
    raw = MagicMock()
    raw.fetchall.return_value = [(1,)]
    sql = 'MERGE INTO iceberg.ops.transfermarkt_reader_state t USING x ON true WHEN MATCHED THEN UPDATE SET revision=2'
    assert _drain(raw, sql) == [(1,)]
    assert raw.fetchall.call_count == 1
    raw.reset_mock()
    adapted = writer.CommittingCursor(raw)
    assert _drain(adapted, sql) == [(1,)]
    assert raw.fetchall.call_count == 1


def test_parent_immutable_events_append_only_new_cumulative_delta(monkeypatch):
    from dags.scripts import run_transfermarkt_scope_cycle as cycle
    from tests.unit.utils.test_transfermarkt_current_write import MemoryDB
    from copy import deepcopy
    db = MemoryDB()
    fields = cycle.PROXY_EVENT_FIELDS
    initial = {'parent_cycle_id': 'parent', 'scopes': {'scope': {'child_cycle_id': 'child',
        'manifest_digest': 'first', 'by_entity': {'market_value_points': dict.fromkeys(fields, 10)}}}}
    # Exercise the event journal's real SQL without unrelated seven-entity shadow.
    monkeypatch.setattr(cycle, 'proxy_ledger_merge_sql', lambda _: 'SELECT 1')
    cycle.persist_parent_proxy_ledger(initial, connection_factory=lambda: db)
    next_receipt = deepcopy(initial)
    next_receipt['scopes']['scope']['manifest_digest'] = 'second'
    next_receipt['scopes']['scope']['by_entity']['market_value_points'] = dict.fromkeys(fields, 16)
    cycle.persist_parent_proxy_ledger(next_receipt, connection_factory=lambda: db)
    cycle.persist_parent_proxy_ledger(next_receipt, connection_factory=lambda: db)
    rows = db.sql.execute('SELECT requests FROM transfermarkt_proxy_ledger_events_v1 ORDER BY requests').fetchall()
    assert rows == [(6,), (10,)]
    assert db.sql.execute('SELECT SUM(requests) FROM transfermarkt_proxy_ledger_events_v1').fetchone()[0] == 16
    old = deepcopy(next_receipt)
    old['scopes']['scope']['by_entity']['market_value_points']['requests'] = 15
    with pytest.raises(cycle.ScopeCycleError, match='regressed'):
        cycle.persist_parent_proxy_ledger(old, connection_factory=lambda: db)
    assert db.sql.execute('SELECT COUNT(*) FROM transfermarkt_proxy_ledger_events_v1').fetchone()[0] == 2


@pytest.mark.parametrize('policy_name', ['standing_approval_policy.json', 'standing_backfill_policy.json'])
def test_additive_safety_ops_permission_migration_preserves_only_exact_old_body(policy_name):
    from dags.scripts import run_transfermarkt_scope_cycle as cycle
    from dags.utils.transfermarkt_approval import load_standing_policy
    from dataclasses import replace
    from pathlib import Path
    policy = load_standing_policy(Path(cycle.__file__).parents[1] / ('configs/transfermarkt/' + policy_name))
    original = replace(policy, allowed_write_tables=tuple(table for table in policy.allowed_write_tables if table not in cycle.CAREER_SAFETY_OPS_TABLES))
    assert cycle.standing_policy_hash_compatible(policy, original.policy_hash)
    assert cycle.CAREER_SAFETY_OPS_TABLES <= cycle.required_write_tables('dual')
    assert cycle.CAREER_SAFETY_OPS_TABLES <= cycle.required_write_tables('native-only')
    changed = replace(policy, paid_proxy=replace(policy.paid_proxy, request_limit=policy.paid_proxy.request_limit + 1))
    assert not cycle.standing_policy_hash_compatible(changed, original.policy_hash)
    assert not cycle.standing_policy_hash_compatible(policy, '0' * 64)


def test_pending_prewrite_anchor_protects_compaction_retention_gap(monkeypatch):
    from utils import maintenance_tasks as maintenance
    monkeypatch.setattr(writer, 'shared_writer_lock_ready', lambda: True)
    monkeypatch.setattr(maintenance, '_fetch_scalar', lambda _conn, sql: 1 if 'snapshot_anchors' in sql else 0)
    execute = MagicMock()
    monkeypatch.setattr(maintenance, '_exec_alter', execute)
    result = maintenance._maintain_one(MagicMock(), 'iceberg.bronze.transfermarkt_transfer_events', '30d')
    assert result['retention_skipped'] and result['protected_receipt_count'] == 1
    execute.assert_not_called()


def test_squad_context_columns_keep_types_when_a_batch_is_all_null():
    # #1406 adds the columns to live tables: whichever batch writes first may
    # carry no loan, no injury and no known number at all.
    import pyarrow as pa
    from scrapers.transfermarkt import scraper as tm
    from scrapers.transfermarkt.writer import TransfermarktIcebergWriter

    row = {column: None for column in tm.SQUAD_MEMBERSHIP_COLUMNS}
    row.update({'competition_id': 'GB1', 'edition_id': '2026', 'club_id': '11', 'player_id': '1'})
    frame = tm._with_metadata([row], tm.SQUAD_MEMBERSHIP_COLUMNS, entity_type='squad_memberships', batch_id='b')
    schema = TransfermarktIcebergWriter()._pandas_to_arrow(frame).schema
    types = {field.name: field.type for field in schema}
    assert {column: types[column] for column in ('shirt_number', 'signed_from_fee_eur')} == {
        'shirt_number': pa.int64(), 'signed_from_fee_eur': pa.int64()}
    assert types['is_on_loan'] == types['is_captain'] == pa.bool_()
    assert {types[column] for column in tm.SQUAD_DATE_COLUMNS} == {pa.date32()}


def _trino_response(query_id, **fields):
    from requests import Response

    response = Response()
    response.status_code = 200
    response._content = json.dumps({
        'id': query_id, 'stats': {}, 'infoUri': 'http://offline.invalid/query', **fields,
    }).encode()
    return response


@pytest.mark.parametrize('boundary', ['pages', 'receipt'])
def test_one_accepted_post_per_journalled_dbapi_call(monkeypatch, tmp_path, boundary):
    # Round 8 finding 1. Count accepted HTTP POSTs below the installed DBAPI.
    import requests
    from trino import dbapi
    from trino.exceptions import TrinoConnectionError

    submissions = []
    sql = f'INSERT INTO {boundary} VALUES (?)'
    params = ('capture',)

    class LostResponses(requests.Session):
        def send(self, request, **kwargs):
            assert request.method == 'POST'
            submissions.append(request.body)
            raise requests.ConnectionError('Connection reset after accepted POST')

    connect = dbapi.connect

    def offline(**options):
        return connect(http_session=LostResponses(), **options)

    monkeypatch.setattr(dbapi, 'connect', offline)
    monkeypatch.setattr(writer.time, 'sleep', lambda _: None)
    monkeypatch.setenv('TM_CORE_WRITE_JOURNAL_DIR', str(tmp_path / 'journal'))
    monkeypatch.delenv('TRINO_PASSWORD', raising=False)

    with native_writer.journalled_write():
        connection = native_writer._journal_connection(lambda: native_writer.CommittingConnection(
            dbapi.connect(host='offline.invalid', user='test')))
        key = ('ops', boundary)
        landed = []

        def insert():
            native_writer._insert_once(connection, key, sql, params, lambda: tuple(landed), params)

        with pytest.raises(TrinoConnectionError):
            insert()
        with pytest.raises(RuntimeError, match='still pending'):
            insert()
        landed.append('capture')  # the only accepted submission finally commits
        insert()
    assert len(submissions) == 1
    assert sql.encode() in submissions[0]


def test_parameterized_insert_keeps_its_dml_id_across_a_lost_poll(monkeypatch, tmp_path):
    # Round 8 finding 2. Legacy cleanup would return q_deallocate while the
    # INSERT was still queued. Exercise execute() polling inside the DBAPI.
    import requests
    from trino import dbapi
    from trino.exceptions import TrinoConnectionError, TrinoUserError

    monkeypatch.setenv('TM_CORE_WRITE_JOURNAL_DIR', str(tmp_path / 'journal'))
    posts = []
    rejected = dict(errorName='QUERY_QUEUE_FULL', errorCode=1, errorType='USER_ERROR',
                    message='rejected at admission')

    class Coordinator(requests.Session):
        def send(self, request, **kwargs):
            if request.method == 'GET':
                raise requests.ConnectionError('poll response lost')
            if request.method == 'DELETE':  # best effort cursor cleanup
                response = _trino_response('q_insert')
                response.status_code = 204
                return response
            assert request.method == 'POST'
            sql = request.body.decode()
            posts.append(sql)
            if sql.startswith("EXECUTE IMMEDIATE 'SELECT 1'"):
                return _trino_response('q_probe', error=rejected)
            if sql.startswith('PREPARE '):
                return _trino_response('q_prepare')
            if sql.startswith('DEALLOCATE '):
                return _trino_response('q_deallocate', error=rejected)
            return _trino_response('q_insert', nextUri='http://offline.invalid/results/q_insert')

    def connect():
        return dbapi.connect(host='offline.invalid', user='test', http_session=Coordinator(),
                             max_attempts=1, legacy_prepared_statements=True)

    sql = 'INSERT INTO receipts VALUES (?)'
    legacy = connect().cursor()
    with pytest.raises(TrinoUserError) as cleanup:
        legacy.execute(sql, ('capture',))
    assert cleanup.value.query_id == 'q_deallocate' and legacy.query_id == 'q_insert'
    assert [post.split()[0] for post in posts] == ['PREPARE', 'EXECUTE', 'DEALLOCATE']
    posts.clear()
    connection = native_writer._journal_connection(connect)
    key = ('ops', 'receipt')
    with pytest.raises(TrinoConnectionError):
        native_writer._insert_once(connection, key, sql, ('capture',), lambda: None, ('capture',))
    assert posts == ["EXECUTE IMMEDIATE 'INSERT INTO receipts VALUES (?)' USING 'capture'"]
    journal = native_writer.write_journal
    assert journal.statement_query(journal.pending_statement(key)) == 'q_insert'
    from tests.unit.scrapers.test_transfermarkt_native_writer import CoreDB
    history = CoreDB()
    history.sql.executemany('INSERT INTO test_query_history VALUES (?, ?, ?)', [
        ('q_deallocate', 'FAILED', 'QUERY_QUEUE_FULL'), ('q_insert', 'QUEUED', None)])
    with pytest.raises(RuntimeError, match='still pending'):
        native_writer._settle_statement(history, key, native_writer._digest(('capture',)), lambda: False)


@pytest.mark.parametrize('boundary', ['original', 'repair', 'before-reservation', 'reserved-tail', 'rejected-mapped', 'rejected-cleanup',
                                      'linked-worklist', 'linked-general', 'linked-original', 'general-with-original',
                                      'general-before-receipt-reservation', 'exact-step-predecessor',
                                      'retired-receipt-predecessor', 'reserved-general-predecessor',
                                      'reserved-worklist-predecessor', 'reserved-step-predecessor', 'completed-worklist-predecessor',
                                      'completed-worklist-empty', 'returned-before-marker', 'promoted-before-marker'])
def test_two_retrying_writers_submit_one_receipt_tail(tmp_path, monkeypatch, boundary):
    # Round 19 finding 1
    # Round 19 finding 2
    # Round 21 finding 4
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from tests.unit.scrapers import test_transfermarkt_native_writer as native

    monkeypatch.setenv('TM_CORE_WRITE_JOURNAL_DIR', str(tmp_path / 'journal'))
    db = native.CoreDB()
    shared = sqlite3.connect(':memory:', check_same_thread=False)
    db.sql.backup(shared)
    db.sql.close()
    db.sql = shared
    plans = native._representation_packet(('7', '9'), native.CLOCK)
    if boundary == 'repair':
        native.write(db, plans)
        db.sql.execute(f'DELETE FROM {native.RECEIPTS}')
    hashes, digest = native_writer._bundle_identity(plans, 'run-1')
    members = [native_writer._receipt_id(h, 'run-1', digest) for h in hashes]
    if boundary in ('before-reservation', 'reserved-tail'):
        # Round 24 finding 2
        # Round 23 finding 3
        native.write(db, plans)
        db.sql.execute(f'DELETE FROM {native.RECEIPTS} WHERE receipt_id=?', (members[-1],))
        with monkeypatch.context() as patch:
            if boundary == 'before-reservation':
                patch.setattr(native.write_journal, 'reserve_submission', native._r22_stop)
            else:
                patch.setattr(native_writer, '_merge_receipts', native._r22_stop)
            with pytest.raises(OSError):
                native.write(db, plans)
        head = native.write_journal.submission_head(members[0])
        if boundary == 'before-reservation':
            (_, body), = native.write_journal.pending_intents({})
            assert body['payload']['predecessor_head'] == native_writer._digest(head)
        else:
            assert 'statement' not in head and head['receipt_repair']['missing'] == [members[-1]]
    elif boundary in ('returned-before-marker', 'promoted-before-marker'):
        # Round 39 finding 10
        # Round 38 finding 7
        with monkeypatch.context() as patch:
            native._capture_returned_queries(patch, db, [native_writer.CORE_RECEIPTS_TABLE])
            saved = native._r37_capture_settlement(
                patch, 'statement-queries', lambda key: key == [native_writer.CORE_RECEIPTS_TABLE, members[0]])
            native.write(db, plans)
        record, pending, attempt, _, mapping = saved
        for path in (record, pending, attempt, mapping):
            path.write_bytes(saved[path])
        if boundary == 'promoted-before-marker':
            returned = native.write_journal._read_record(record)
            native.write_journal.verified_operation(returned['statement'], returned['query_id'])
        db.sql.execute(f'DELETE FROM {native.RECEIPTS} WHERE receipt_id=?', (members[-1],))
    elif boundary.startswith('completed-worklist-'):
        # Round 37 finding 1
        # Round 36 finding 1
        _, plans, _, _, record, attempts = native._r32_repaired_packet_missing_receipt(monkeypatch, db=db)
        native._r32_stop_before_receipt_reservation(monkeypatch, lambda: native.write(db, plans))
        db.sql.execute(f'INSERT INTO {native.RECEIPTS} SELECT * FROM nine')
        native._r28_interrupt(monkeypatch, native.write_journal, 'release_obsolete_guards', lambda: native.write(db, plans))
        (completed, _), = native.write_journal.pending_intents({})
        db.sql.execute(f'DELETE FROM {native.RECEIPTS} WHERE receipt_id=?', (members[-1],))
        if boundary == 'completed-worklist-predecessor':
            record.write_bytes(attempts[1])
    elif boundary == 'reserved-worklist-predecessor':
        # Round 35 finding 5
        _, plans, _, _, record, attempts = native._r32_repaired_packet_missing_receipt(monkeypatch, db=db)
        native._r28_interrupt(monkeypatch, native_writer, '_merge_receipts', lambda: native.write(db, plans))
        record.write_bytes(attempts[1])
    elif boundary == 'reserved-step-predecessor':
        # Round 35 finding 6
        _, record = native._r33_restore_step_predecessor(db, plans, monkeypatch, unreserved=False)
        previous = record.read_bytes()
        record.unlink()
        table = plans[0].table
        db.sql.execute(f"CREATE TABLE seven AS SELECT * FROM {table} WHERE player_id='7'")
        db.sql.execute(f"DELETE FROM {table} WHERE player_id='7'")
        native._r28_interrupt(monkeypatch, native.write_journal, 'reserve_scopes', lambda: native.write(db, plans))
        db.sql.execute(f'INSERT INTO {table} SELECT * FROM seven')
        record.write_bytes(previous)
    elif boundary == 'reserved-general-predecessor':
        # Round 34 finding 1
        _, plans, _, _, record, attempts = native._r32_repaired_packet_missing_receipt(monkeypatch, db=db)
        table = plans[0].table
        db.sql.execute(f"CREATE TABLE seven AS SELECT * FROM {table} WHERE player_id='7'")
        db.sql.execute(f"DELETE FROM {table} WHERE player_id='7'")
        native._r28_interrupt(monkeypatch, native.write_journal, 'reserve_scopes', lambda: native.write(db, plans))
        db.sql.execute(f'INSERT INTO {table} SELECT * FROM seven')
        record.write_bytes(attempts[1])
    elif boundary == 'retired-receipt-predecessor':
        # Round 34 finding 5
        native._r34_restore_receipt_predecessor(db, plans, monkeypatch)
    elif boundary == 'exact-step-predecessor':
        # Round 33 finding 7
        native._r33_restore_step_predecessor(db, plans, monkeypatch, unreserved=True)
    elif boundary == 'general-before-receipt-reservation':
        # Round 32 finding 6
        native.write(db, plans)
        db.sql.execute(f"DELETE FROM {plans[0].table} WHERE player_id='7'")
        db.sql.execute(f'DELETE FROM {native.RECEIPTS} WHERE receipt_id=?', (members[0],))
        native._r32_stop_before_receipt_reservation(monkeypatch, lambda: native.write(db, plans))
    elif boundary == 'general-with-original':
        # Round 31 finding 7
        native._r28_overlapping_worklists(tmp_path, monkeypatch, db, plans, 'original', general=True)
    elif boundary.startswith('linked-'):
        # Round 29 finding 9
        # Round 28 finding 7
        native._r28_overlapping_worklists(tmp_path, monkeypatch, db, plans, boundary.removeprefix('linked-'))
    elif boundary.startswith('rejected-'):
        # Round 22 finding 3
        native._restore_rejected_tail_mapping(monkeypatch, db, plans, members[-1], cleanup=boundary == 'rejected-cleanup')
    else:
        with monkeypatch.context() as patch:
            submitted = native._interrupt_ops_insert(patch, db, native_writer.CORE_RECEIPTS_TABLE, 'first',
                                                      landed=True, member=members[0])
            with pytest.raises(TrinoAmbiguousWriteError):
                native.write(db, plans)
        assert len(submitted) == 1
    start = len(db.events)
    ready = Barrier(2)

    def retry():
        writer = native.CoreWriter(db)
        ready.wait(timeout=10)
        ack = native_writer.write_core_bundle(lambda: db, writer, plans, run_id='run-1',
                                              universe_version='core-universe-v1', committed_at=native.CLOCK)
        return ack, writer.writes

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = [pool.submit(retry) for _ in range(2)]
        ack, writes = first.result(timeout=20)
        assert ack['verified'] and writes == [] and second.result(timeout=20) == (ack, [])
    inserts = [sql for sql in db.events[start:] if sql.startswith('INSERT INTO ')]
    assert len(inserts) == 1 and inserts[0].startswith('INSERT INTO ' + native_writer.CORE_RECEIPTS_TABLE)
    assert native._receipt_count(db) == 2 and native_writer._stored_receipts(db, members).keys() == set(members)
    assert not native.write_journal.pending_intents({})
    if boundary.startswith('completed-worklist-'):
        assert native.write_journal.submission_head(members[0])['statement']['operation']['intent'] != completed.stem
    db.sql.close()
