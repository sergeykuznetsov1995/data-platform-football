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


def test_pending_prewrite_anchor_protects_compaction_retention_gap(monkeypatch):
    from utils import maintenance_tasks as maintenance
    monkeypatch.setattr(writer, 'shared_writer_lock_ready', lambda: True)
    monkeypatch.setattr(maintenance, '_fetch_scalar', lambda _conn, sql: 1 if 'snapshot_anchors' in sql else 0)
    execute = MagicMock()
    monkeypatch.setattr(maintenance, '_exec_alter', execute)
    result = maintenance._maintain_one(MagicMock(), 'iceberg.bronze.transfermarkt_transfer_events', '30d')
    assert result['retention_skipped'] and result['protected_receipt_count'] == 1
    execute.assert_not_called()


def _trino_response(query_id, **fields):
    from requests import Response

    response = Response()
    response.status_code = 200
    response._content = json.dumps({
        'id': query_id, 'stats': {}, 'infoUri': 'http://offline.invalid/query', **fields,
    }).encode()
    return response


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
    assert connection.max_attempts == 1
    assert connection.legacy_prepared_statements is False
