"""Durable attempt outbox. SQLite commits precede HTTP and Trino publication.

One shared file beside gate.json, WAL + FULL synchronous, survives worker death.
Unfinished starts remain visible forever: never infer a complete window from
successful requests alone. Flush retries MERGE by attempt_id under a process-
shared publication lock; rows are retained locally for coverage/recovery.
"""
from __future__ import annotations

import json
import errno
import logging
import math
import fcntl
import os
import socket
import sqlite3
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from scrapers.base.pyiceberg_writer import WriteSpec

from .journal import (
    OPS_DATABASE,
    _execute,
    _literal,
    ops_table_exists,
    sql_columns_to_arrow_schema,
)
from .pace import utc
from .trino_manager import ensure_pyiceberg_table, extract_pyiceberg_writer

logger = logging.getLogger(__name__)

ATTEMPT_TABLE_NAME = 'espn_http_attempt_v1'
ATTEMPT_TABLE = f'iceberg.ops.{ATTEMPT_TABLE_NAME}'
ATTEMPT_COLUMNS = (
    ('attempt_id', 'varchar'), ('run_id', 'varchar'), ('task_id', 'varchar'),
    ('requested_at', 'timestamp(6)'), ('origin', 'varchar'),
    ('endpoint', 'varchar'), ('lane', 'varchar'), ('step', 'integer'),
    ('status', 'integer'), ('timeout', 'boolean'), ('http_ms', 'double'),
    ('direct_bytes', 'bigint'), ('complete', 'boolean'),
    ('measurement_id', 'varchar'),
)
ATTEMPT_ARROW_SCHEMA = sql_columns_to_arrow_schema(ATTEMPT_COLUMNS)

# Local diagnostics only: never persist arbitrary exception names or messages.
_ERROR_TYPES = frozenset({
    'RequestException', 'ConnectionError', 'SSLError', 'ProxyError', 'HTTPError',
    'Timeout', 'ConnectTimeout', 'ReadTimeout', 'ReadTimeoutError', 'TimeoutError',
    'ConnectTimeoutError', 'NewConnectionError', 'NameResolutionError',
    'MaxRetryError', 'ProtocolError', 'ResponseError', 'DecodeError',
    'ChunkedEncodingError', 'ContentDecodingError', 'TooManyRedirects',
    'InvalidURL', 'InvalidSchema', 'MissingSchema', 'InvalidHeader',
    'RetryError', 'IncompleteRead', 'InvalidChunkLength', 'OSError',
    'ConnectionResetError', 'ConnectionAbortedError', 'ConnectionRefusedError',
    'BrokenPipeError', 'ValueError', 'error', '_ReadLimitExceeded',
    'gaierror', 'herror', 'SSLCertVerificationError', 'RemoteDisconnected',
})
_ERROR_PHASES = frozenset({'request', 'read', 'close'})
_MAX_ERROR_CHAIN = 8
_ERROR_NUMBERS = frozenset(errno.errorcode) | frozenset(
    value for name, value in vars(socket).items()
    if name.startswith('EAI_') and type(value) is int
)


def safe_error_type(value):
    return value if type(value) is str and value in _ERROR_TYPES else 'OtherTransportError'


def transport_error(row):
    """A finished request that failed before any response, with a known transport error.

    Owner decision #2090: such a connection break is an ordinary failed request,
    counted in the error share; it never resets the window. finish() alone
    writes ``error_type``, so a lost start (no finish) never matches.
    """
    return (row['status'] is None and not row['timeout'] and row['http_ms'] is not None
            and row.get('error_phase') == 'request' and row.get('error_type') in _ERROR_TYPES)


def attempt_covered(row):
    """Durable evidence of one attempt: an HTTP status, a timeout or a transport error."""
    return transport_error(row) or (row['complete'] and row['http_ms'] is not None
                                    and (row['status'] is not None or row['timeout']))


def safe_error_chain(value):
    """Keep only bounded class labels and known numeric error codes."""
    if type(value) not in (list, tuple):
        return None
    result = []
    for node in value[:_MAX_ERROR_CHAIN]:
        if type(node) is not dict:
            continue
        number = node.get('errno')
        result.append({'type': safe_error_type(node.get('type')),
                       'errno': number if type(number) is int and number in _ERROR_NUMBERS else None})
    return result


def safe_session_diagnostics(value):
    """Local Session lifecycle only; this does not attest TCP connection reuse."""
    if type(value) is not dict:
        return {}
    sequence, idle, recycled = (value.get('session_sequence'),
                               value.get('session_idle_ms'), value.get('session_recycled'))
    return dict(
        session_sequence=sequence if type(sequence) is int and 1 <= sequence <= 2**63 - 1 else None,
        session_idle_ms=idle if type(idle) in (int, float) and 0 <= idle <= 2**63 - 1 and math.isfinite(idle) else None,
        session_recycled=recycled if type(recycled) is bool else None,
    )


def exception_chain(error):
    """Inspect exception objects without rendering messages or custom properties."""
    pending, seen, result = [error], set(), []
    while pending and len(result) < _MAX_ERROR_CHAIN:
        current = pending.pop(0)
        if not issubclass(type(current), BaseException) or id(current) in seen:
            continue
        seen.add(id(current))
        number = OSError.errno.__get__(current) if issubclass(type(current), OSError) else None
        if issubclass(type(number), int) and type(number) is not bool:
            number = int.__int__(number)
        result.append({'type': type.__dict__['__name__'].__get__(type(current)), 'errno': number})
        # Built-in descriptors bypass exception subclasses' arbitrary properties.
        attributes = BaseException.__dict__['__dict__'].__get__(current)
        links = [BaseException.__cause__.__get__(current),
                 BaseException.__context__.__get__(current), dict.get(attributes, 'reason')]
        links.extend(tuple.__getitem__(BaseException.args.__get__(current), slice(_MAX_ERROR_CHAIN)))
        pending.extend(node for node in links if issubclass(type(node), BaseException)
                       and id(node) not in seen)
    return safe_error_chain(result)


class AttemptJournal:
    def __init__(self, path, *, utcnow_fn=lambda: datetime.now(timezone.utc)):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._db() as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE IF NOT EXISTS attempts (id TEXT PRIMARY KEY, requested_at TEXT NOT NULL, payload TEXT NOT NULL, dirty INTEGER NOT NULL)')
            db.execute('CREATE INDEX IF NOT EXISTS attempts_requested_at ON attempts(requested_at)')
            db.execute('CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
            db.execute('INSERT OR IGNORE INTO metadata VALUES (?, ?)', ('created_at', utc(utcnow_fn()).isoformat()))

    @contextmanager
    def _db(self):
        db = sqlite3.connect(self.path, timeout=120)
        try:
            db.execute('PRAGMA synchronous=FULL')
            with db:
                yield db
        finally:
            db.close()

    def begin(self, *, run_id, task_id, requested_at, origin, endpoint, lane, step, measurement_id=None):
        row = dict(attempt_id=uuid.uuid4().hex, run_id=run_id, task_id=task_id,
                   requested_at=utc(requested_at).isoformat(), origin=origin,
                   endpoint=endpoint, lane=lane, step=step, status=None,
                   timeout=False, http_ms=None, direct_bytes=0, complete=False,
                   measurement_id=measurement_id)
        # Store only approved origin and endpoint labels, never URL/query/error.
        from .transport_contracts import normalize_transport_origin, EndpointType
        row['origin'] = normalize_transport_origin(origin)
        row['endpoint'] = EndpointType.parse(endpoint).value
        with self._db() as db:
            db.execute('INSERT INTO attempts VALUES (?, ?, ?, 1)',
                       (row['attempt_id'], row['requested_at'], json.dumps(row)))
        return row['attempt_id']

    def finish(self, attempt_id, *, status, timeout, http_ms, direct_bytes, complete=True,
               error_type=None, error_phase=None, error_chain=None, session_diagnostics=None):
        with self._db() as db:
            db.execute('BEGIN IMMEDIATE')
            found = db.execute('SELECT payload FROM attempts WHERE id=?', (attempt_id,)).fetchone()
            if found is None:
                raise RuntimeError('attempt start missing; coverage lost')
            row = json.loads(found[0])
            row.update(status=status, timeout=bool(timeout), http_ms=http_ms,
                       direct_bytes=direct_bytes, complete=bool(complete))
            row.update(error_type=safe_error_type(error_type) if error_type is not None else None,
                       error_phase=error_phase if type(error_phase) is str and error_phase in _ERROR_PHASES else None,
                       error_chain=safe_error_chain(error_chain))
            row.update(safe_session_diagnostics(session_diagnostics))
            db.execute('UPDATE attempts SET payload=?, dirty=1 WHERE id=?', (json.dumps(row), attempt_id))

    def rows(self, start=None, end=None):
        where, args = [], []
        for value, operator in ((start, ">="), (end, "<")):
            if value is not None:
                where.append("requested_at " + operator + " ?")
                args.append(utc(value).isoformat())
        sql = "SELECT payload FROM attempts"
        if where:
            sql += " WHERE " + " AND ".join(where)
        with self._db() as db:
            return [json.loads(r[0]) for r in db.execute(sql + " ORDER BY requested_at, rowid", args)]

    def coverage(self, start, end):
        """Local completeness only; PR B must additionally prove load/freshness."""
        start, end = utc(start), utc(end)
        with self._db() as db:
            created = datetime.fromisoformat(db.execute("SELECT value FROM metadata WHERE key='created_at'").fetchone()[0])
            rows = [json.loads(r[0]) for r in db.execute('SELECT payload FROM attempts WHERE requested_at>=? AND requested_at<?', (start.isoformat(), end.isoformat()))]
        return created <= start < end and bool(rows) and all(attempt_covered(r) for r in rows)

    def flush(self, conn, *, max_batches=None, blocking=True, before=None, lane=None,
              measured=None, batch_size=200):
        """Recover dirty starts/results, idempotently, in batches.

        ``lane``/``measured`` select one owner's rows (None = every worker's rows); an
        owner never drains another lane's tail. A separate flock serializes publishers
        without blocking HTTP recording. If Trino commits and the caller dies before
        SQLite acknowledgement, replay updates that id.
        Incomplete starts are published too and subsequently updated on finish.
        """
        timer = time.monotonic()
        descriptor = os.open(str(self.path) + '.publish.lock', os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
            except BlockingIOError:
                return 0
            pywriter = extract_pyiceberg_writer(conn)
            if pywriter is not None:
                ensure_pyiceberg_table(
                    pywriter, OPS_DATABASE, ATTEMPT_TABLE_NAME, ATTEMPT_ARROW_SCHEMA
                )
            elif not ops_table_exists(conn, ATTEMPT_TABLE_NAME):
                _execute(conn, 'CREATE SCHEMA IF NOT EXISTS iceberg.ops')
                columns = ', '.join(f'{name} {kind}' for name, kind in ATTEMPT_COLUMNS)
                _execute(conn, f'CREATE TABLE IF NOT EXISTS {ATTEMPT_TABLE} ({columns})')
            count = self._flush_locked(
                conn,
                max_batches=max_batches,
                before=before,
                lane=lane,
                measured=measured,
                batch_size=batch_size,
                pywriter=pywriter,
            )
            logger.info('ESPN attempts published: %d rows, lane=%s, %.1fs',
                        count, lane or 'all', time.monotonic() - timer)
            return count
        finally:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            finally:
                os.close(descriptor)

    def _flush_locked(self, conn, *, max_batches=None, before=None, lane=None, measured=None,
                      batch_size=200, pywriter=None):
        where, args = ['dirty=1'], []
        if before is not None:
            where.append('requested_at<?')
            args.append(utc(before).isoformat())
        if lane is not None:
            where.append("json_extract(payload, '$.lane')=?")
            args.append(lane)
        if measured is not None:
            where.append("json_extract(payload, '$.measurement_id') IS "
                         + ('NOT NULL' if measured else 'NULL'))
        select = 'SELECT id, payload FROM attempts WHERE ' + ' AND '.join(where) + ' LIMIT ?'
        count = batches = 0
        while max_batches is None or batches < max_batches:
            with self._db() as db:
                pending = db.execute(select, (*args, batch_size)).fetchall()
            if not pending:
                return count
            rows = [json.loads(payload) for _, payload in pending]
            if pywriter is not None:
                grouped: dict[tuple[tuple[str, str], ...], list[dict]] = {}
                for row in rows:
                    row['requested_at'] = datetime.fromisoformat(row['requested_at'])
                    clean_row = {name: row.get(name) for name, _ in ATTEMPT_COLUMNS}
                    clean_row['timeout'] = bool(clean_row['timeout'])
                    clean_row['complete'] = bool(clean_row['complete'])
                    if clean_row['run_id'] and clean_row['lane']:
                        scope_key = (
                            ('run_id', str(clean_row['run_id'])),
                            ('lane', str(clean_row['lane'])),
                        )
                    elif clean_row['run_id']:
                        scope_key = (('run_id', str(clean_row['run_id'])),)
                    else:
                        scope_key = (('attempt_id', str(clean_row['attempt_id'])),)
                    grouped.setdefault(scope_key, []).append(clean_row)
                for scope_key, group_rows in grouped.items():
                    pywriter.commit_batch(
                        group_rows,
                        WriteSpec(
                            database=OPS_DATABASE,
                            table=ATTEMPT_TABLE_NAME,
                            mode='upsert_scope',
                            natural_key=('attempt_id',),
                            scope_filter=dict(scope_key),
                            source='espn',
                            dedup_policy='keep_last',
                        ),
                    )
            else:
                values = []
                for row in rows:
                    row['requested_at'] = datetime.fromisoformat(row['requested_at'])
                    values.append('(' + ', '.join(
                        ('TRUE' if row[name] else 'FALSE') if kind == 'boolean' else _literal(row[name], kind)
                        for name, kind in ATTEMPT_COLUMNS
                    ) + ')')
                names = ', '.join(name for name, _ in ATTEMPT_COLUMNS)
                updates = ', '.join(f'{name}=s.{name}' for name, _ in ATTEMPT_COLUMNS if name != 'attempt_id')
                inserts = ', '.join(f's.{name}' for name, _ in ATTEMPT_COLUMNS)
                sql = (f'MERGE INTO {ATTEMPT_TABLE} t USING (VALUES ' + ', '.join(values)
                       + f') s ({names}) ON t.attempt_id=s.attempt_id '
                       + f'WHEN MATCHED THEN UPDATE SET {updates} '
                       + f'WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({inserts})')
                _execute(conn, sql)
            with self._db() as db:
                # An in-flight request may have finished during publication.
                # Acknowledge only the exact version sent, then replay updates.
                db.executemany('UPDATE attempts SET dirty=0 WHERE id=? AND payload=?', pending)
            count += len(pending)
            batches += 1
        return count

    def pending(self, *, before=None):
        """Unacknowledged versions remain durable across stop and restart."""
        with self._db() as db:
            return db.execute('SELECT COUNT(*) FROM attempts WHERE dirty=1'
                              + (' AND requested_at<?' if before is not None else ''),
                              (utc(before).isoformat(),) if before is not None else ()).fetchone()[0]
