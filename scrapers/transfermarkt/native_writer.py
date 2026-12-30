"""Mono-native Transfermarkt writer: lock/commit-retry primitives (#2404).

Layer 5 of the rewrite (#2400). The cross-process lock and the Iceberg
commit-conflict retry ladder moved here verbatim from ``writer.py``, which
keeps re-exporting them for the donor stack. HTTP and parsing never hold the
lock; all TM processes on the scheduler must share its path (the shared
Airflow logs volume).
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from contextlib import closing, contextmanager
import fcntl
import json
import logging
import math
import os
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
from re import fullmatch
from typing import Any, NamedTuple, Sequence
from uuid import uuid4

from . import section_catalog
import random
import re
import threading
import time
from types import MappingProxyType, SimpleNamespace

try:
    from trino.dbapi import Connection as TrinoConnection
    from trino.exceptions import TrinoQueryError
except ImportError:  # the donor modules also support imports without the DBAPI
    TrinoConnection = TrinoQueryError = ()

from scrapers.base.trino_manager import (
    TrinoAmbiguousWriteError, _is_definite_iceberg_commit_conflict, _is_iceberg_commit_conflict,
)


def _canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')


_MUTEX = threading.RLock()


_LOCAL = threading.local()


_MUTATION = re.compile(r'^\s*(?:/\*.*?\*/\s*)*(MERGE|INSERT|DELETE|UPDATE|CREATE|ALTER|DROP|TRUNCATE)\b', re.I | re.S)


def shared_writer_lock_ready():
    """Prove a configured lock aliases the approved shared host file.

    Separate scheduler logs volumes are not a common lock. Maintenance must
    skip TM until delivery supplies both path and host device/inode proof.
    Ingest retains its existing common TM-volume default before that rollout.
    """
    path = os.environ.get('TM_WRITER_LOCK_PATH')
    expected = os.environ.get('TM_WRITER_LOCK_SHARED_FILE_ID')
    if not path or not expected:
        return False
    stat = Path(path).stat()
    actual = f'{stat.st_dev}:{stat.st_ino}'
    if actual != expected:
        raise RuntimeError('Transfermarkt writer lock is not the approved shared host file')
    return True


@contextmanager
def writer_lock():
    """Reentrant within one thread, exclusive across processes and threads."""
    with _MUTEX:
        if getattr(_LOCAL, 'depth', 0):
            _LOCAL.depth += 1
            try:
                yield
            finally:
                _LOCAL.depth -= 1
            return
        if os.environ.get('TM_WRITER_LOCK_SHARED_FILE_ID'):
            shared_writer_lock_ready()
        path = Path(os.environ.get('TM_WRITER_LOCK_PATH', '/opt/airflow/logs/transfermarkt-writer.lock'))
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a+') as handle:
            # Deadline-aware polling keeps a waiting writer inside its portion.
            deadline = getattr(_LOCAL, 'deadline', None)
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if deadline is not None and time.monotonic() >= deadline:
                        raise TimeoutError('Transfermarkt writer lock deadline exceeded')
                    time.sleep(0.05)
            _LOCAL.depth = 1
            try:
                yield
            finally:
                _LOCAL.depth = 0
                fcntl.flock(handle, fcntl.LOCK_UN)


@contextmanager
def writer_deadline(deadline):
    previous = getattr(_LOCAL, 'deadline', None)
    _LOCAL.deadline = deadline
    try:
        yield
    finally:
        _LOCAL.deadline = previous


@contextmanager
def journalled_write():
    """Mark the statements of this thread as belonging to a journalled unit.

    Staging uses a single-submit transport. The target cursor fences its
    own dispatch across calls under the shared writer lock.
    """
    previous = getattr(_LOCAL, 'journalled', False)
    previous_packet = getattr(_LOCAL, 'packet', None)
    _LOCAL.journalled = True
    _LOCAL.packet = None
    try:
        yield
    finally:
        _LOCAL.journalled = previous
        _LOCAL.packet = previous_packet


def write_is_journalled() -> bool:
    return bool(getattr(_LOCAL, 'journalled', False))


def _journal_connection(factory):
    """Configure the bundle-owned DBAPI connection before it constructs any requests."""
    connection = factory()
    raw = connection._connection if isinstance(connection, CommittingConnection) else connection
    if isinstance(raw, TrinoConnection):
        raw.max_attempts = 1
        raw.legacy_prepared_statements = False
    return connection


def _execute_committing(operation, *, attempts=4):
    """Retry only explicit Iceberg commit conflicts; drain inside operation."""
    for attempt in range(attempts):
        try:
            with writer_lock():
                return operation()
        except Exception as exc:
            if attempt + 1 == attempts or not (_is_iceberg_commit_conflict(exc) or 'ICEBERG_COMMIT_ERROR' in str(exc)):
                raise
            delay = min(2.0, 0.1 * 2 ** attempt) + random.uniform(0, 0.1)
            deadline = getattr(_LOCAL, 'deadline', None)
            if deadline is not None and time.monotonic() + delay >= deadline:
                raise TimeoutError('Transfermarkt commit retry deadline exceeded') from exc
            time.sleep(delay)


def execute_statement(cursor, sql, params=None):
    """Execute reads normally; mutation results must be consumed before return."""
    if not _MUTATION.match(sql):
        return cursor.execute(sql, tuple(params)) if params is not None else cursor.execute(sql)
    def commit():
        cursor.execute(sql, tuple(params)) if params is not None else cursor.execute(sql)
        return list(cursor.fetchall())
    return _execute_committing(commit)


class CommittingCursor:
    def __init__(self, cursor):
        self._cursor = cursor
        self._committed_rows = None
    def __getattr__(self, name):
        return getattr(self._cursor, name)
    def execute(self, sql, params=None):
        self._committed_rows = None
        result = execute_statement(self._cursor, sql, params)
        if is_mutation(sql):
            self._committed_rows = result
            return self
        return result
    def execute_once(self, sql, params=None):
        """Run a statement exactly once: the caller resolves an ambiguous commit."""
        result = self._cursor.execute(sql, tuple(params)) if params is not None else self._cursor.execute(sql)
        return list(self._cursor.fetchall()) if is_mutation(sql) else result

    def fetchall(self):
        if self._committed_rows is not None:
            rows, self._committed_rows = self._committed_rows, None
            return rows
        return self._cursor.fetchall()
    def fetchone(self):
        if self._committed_rows is not None:
            return self._committed_rows.pop(0) if self._committed_rows else None
        return self._cursor.fetchone()


class CommittingConnection:
    def __init__(self, connection):
        self._connection = connection
    def __getattr__(self, name):
        return getattr(self._connection, name)
    def cursor(self, *args, **kwargs):
        return CommittingCursor(self._connection.cursor(*args, **kwargs))


class StaleTransfermarktWrite(RuntimeError):
    """An older captured bundle cannot supersede an already committed capture."""


def is_mutation(sql):
    return bool(_MUTATION.match(sql))


def locked_write(function):
    from functools import wraps
    @wraps(function)
    def call(*args, **kwargs):
        with writer_lock():
            return function(*args, **kwargs)
    return call


CORE_RECEIPTS_TABLE = 'iceberg.ops.transfermarkt_core_receipts_v1'


RECEIPT_COLUMNS = (
    'receipt_id', 'target_table', 'entity', 'scope_id', 'cycle_id', 'run_id',
    'universe_version', 'source_capture_id', 'source_body_hash',
    'parser_revision', 'schema_revision', 'natural_key_columns_json',
    'replace_key_columns_json', 'scope_values_json', 'expected_rows',
    'row_count', 'status_counts_json', 'observation_status', 'status_reason',
    'status_proof', 'plan_sha256', 'physical_hash', 'committed_batch',
    'committed_at', 'captured_at',
)


_RECEIPT_BIGINT_COLUMNS = frozenset({'expected_rows', 'row_count'})


_RECEIPT_TIMESTAMPS = frozenset({'committed_at', 'captured_at'})


def core_receipts_ddl() -> str:
    """Create the warehouse evidence table for verified core writes."""
    types = dict.fromkeys(RECEIPT_COLUMNS, 'varchar')
    types.update(dict.fromkeys(_RECEIPT_BIGINT_COLUMNS, 'bigint'))
    types.update(dict.fromkeys(_RECEIPT_TIMESTAMPS, 'timestamp(6)'))
    columns = ', '.join(f'{name} {types[name]}' for name in RECEIPT_COLUMNS)
    return f"CREATE TABLE IF NOT EXISTS {CORE_RECEIPTS_TABLE} ({columns}) WITH (format = 'PARQUET')"


CORE_PAGES_TABLE = 'iceberg.ops.transfermarkt_core_pages_v1'


PAGES_COLUMNS = (
    'receipt_id', 'target_table', 'scope_values_json', 'page_number', 'pages_count',
    'source_url', 'source_capture_id', 'captured_at', 'source_body_hash', 'row_count',
    'rows_sha256', 'acknowledged_at',
)


_PAGES_BIGINT_COLUMNS = frozenset({'page_number', 'pages_count', 'row_count'})


_PAGES_TIMESTAMPS = frozenset({'captured_at', 'acknowledged_at'})


def core_pages_ddl() -> str:
    """Create the warehouse log of the pages every acknowledgement stands for."""
    types = dict.fromkeys(PAGES_COLUMNS, 'varchar')
    types.update(dict.fromkeys(_PAGES_BIGINT_COLUMNS, 'bigint'))
    types.update(dict.fromkeys(_PAGES_TIMESTAMPS, 'timestamp(6)'))
    columns = ', '.join(f'{name} {types[name]}' for name in PAGES_COLUMNS)
    return f"CREATE TABLE IF NOT EXISTS {CORE_PAGES_TABLE} ({columns}) WITH (format = 'PARQUET')"


def _timestamp(value) -> datetime:
    if not isinstance(value, datetime):
        value = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _digest(value) -> str:
    return sha256(_canonical(value)).hexdigest()


_EVIDENCE_COLUMNS = frozenset({
    'source_url', 'source_endpoint', 'raw_capture_id', 'source_capture_id',
    'source_body_hash', 'scope_id', 'cycle_id', 'parser_revision', 'schema_revision',
})


_REQUIRED_ROW_COLUMNS = frozenset({
    'captured_at', 'source_capture_id', 'source_url', 'source_endpoint',
    'raw_capture_id', 'source_body_hash', 'run_id', 'universe_version',
    'parser_revision', 'schema_revision', '_batch_id', '_ingested_at',
})


_CONCLUSIVE_STATUSES = frozenset({
    'observed_present', 'observed_empty', 'explicit_none', 'not_applicable',
})


_STATUSES_WITH_ROWS = frozenset({'observed_present', 'explicit_none'})


_PROOF_STATUSES = frozenset({'observed_empty', 'not_applicable'})


def _nonempty(value) -> bool:
    return isinstance(value, str) and bool(value)


def _check_columns(columns) -> None:
    for name in columns:
        if not isinstance(name, str) or not fullmatch(r'[a-z_][a-z0-9_]*', name):
            raise ValueError(f'invalid core column name: {name!r}')


class _Row(Mapping):
    """A validated plan row: an immutable mapping of its values.

    Hashing, journalling, writing and read-back must all see the content the
    plan validated. The values live in a mapping proxy no other code holds a
    reference to, and the row has neither a writable initialiser nor any
    mutating method: another plan is the way to other rows.
    """

    __slots__ = ('_values',)

    def __init__(self, values):
        # A row is filled once. The initialiser a copy or a pickle starts is
        # that of a new instance; calling it again on a built row refills
        # nothing.
        if hasattr(self, '_values'):
            raise TypeError('core plan rows are read-only: build another plan')
        object.__setattr__(self, '_values', MappingProxyType(dict(values)))

    def __setattr__(self, name, value):
        raise TypeError('core plan rows are read-only: build another plan')

    def __delattr__(self, name):
        raise TypeError('core plan rows are read-only: build another plan')

    def __getitem__(self, column):
        return self._values[column]

    def __iter__(self):
        return iter(self._values)

    def __len__(self):
        return len(self._values)

    def __repr__(self):
        return f'_Row({dict(self._values)!r})'

    def __reduce__(self):
        # copy and pickle rebuild a row through its constructor, never by
        # assigning into it.
        return _Row, (dict(self._values),)


def _plain_rows(rows) -> list[dict]:
    """Plan rows as plain dictionaries: for hashing, journalling and frames."""
    return [dict(row) for row in rows]


def _sorted_rows(rows, natural_keys) -> list[dict]:
    # Keep numeric key ordering even for a bundle containing both ints and strings.
    def key(row):
        return tuple((isinstance(row[col], str), row[col]) for col in natural_keys)

    return sorted(_plain_rows(rows), key=key)


@dataclass(frozen=True)
class NativeWritePlan:
    """One captured entity and its authoritative warehouse scope.

    ``write_mode`` is the lane's replacement semantics, not a shape guess:
    roster lanes REPLACE their club-season scope (departed players leave with
    the old rows); accumulating observation and career lanes MERGE by natural
    key (a later capture adds or updates rows and never deletes the rest).
    ``pages`` is the evidence of a multi-page replacement snapshot: every
    walked page as (source_url, source_capture_id, captured_at,
    source_body_hash, next_url), rowless ones included, because a page that
    contributes no row still has a clock and a body. The manifest is the
    walk: each page names the page its own link leads to and the last one
    names none, so a prefix of a walk is never mistaken for the whole.
    """

    entity: str
    table: str
    ddl: str
    natural_keys: tuple[str, ...]
    scope_columns: tuple[str, ...]
    scope_values: tuple[str, ...]
    rows: tuple[dict, ...] = ()
    captured_at: str = ''
    write_mode: str = 'replace'
    status: str = 'observed_present'
    status_reason: str = ''
    proof: str = ''
    capture_id: str = ''
    evidence: tuple[tuple[str, str], ...] = ()
    pages: tuple[tuple[str, str, str, str, str], ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'scope_values', tuple(self.scope_values))
        object.__setattr__(self, 'evidence', tuple(tuple(item) for item in self.evidence))
        if not isinstance(self.table, str) or not fullmatch(r'transfermarkt_[a-z0-9_]+', self.table):
            raise ValueError('invalid core table name')
        target = 'CREATE TABLE IF NOT EXISTS ' + self.full_table
        if not isinstance(self.ddl, str) or not self.ddl.startswith(target):
            raise ValueError('core DDL target differs from plan table')
        suffix = self.ddl[len(target):]
        if suffix and not (suffix[0].isspace() or suffix.startswith('(')):
            raise ValueError('core DDL target differs from plan table')
        if not self.natural_keys:
            raise ValueError('core natural_keys must be non-empty')
        if not self.scope_columns or len(self.scope_columns) != len(self.scope_values):
            raise ValueError('core scope_columns and scope_values must have equal non-zero length')
        if any(not _nonempty(value) for value in self.scope_values):
            # The writer's staged replacement receives the scope as SQL text.
            raise ValueError('core scope values must be non-empty strings')
        if not self.captured_at:
            raise ValueError('core captured_at must be non-empty')
        if self.captured_at != _canonical_clock(self.captured_at):
            raise ValueError('core captured_at must be a timestamp in its canonical spelling')
        if self.write_mode not in ('replace', 'merge'):
            raise ValueError('core write_mode must be replace or merge')
        if self.status not in _CONCLUSIVE_STATUSES or not _nonempty(self.status_reason):
            raise ValueError('core plan status must be conclusive, with its reason')
        if bool(self.rows) != (self.status in _STATUSES_WITH_ROWS):
            raise ValueError(
                'core plan status and rows disagree: rows need a status that carries '
                'rows, and an absence has none')
        if self.status in _PROOF_STATUSES and not _nonempty(self.proof):
            raise ValueError('core plan proof is required for empty observations')
        self._check_entity_shape()
        # An empty plan has no row to carry its capture lineage; the evidence
        # mapping stands in for it so the receipt stays fully attributable.
        if not self.rows:
            missing = _EVIDENCE_COLUMNS.difference(column for column, _ in self.evidence)
            if missing:
                raise ValueError(f'core empty plan lacks capture evidence: {sorted(missing)}')
            if any(not _nonempty(value) for _, value in self.evidence):
                raise ValueError('core empty plan evidence values must be non-empty')
            if not _nonempty(self.capture_id):
                raise ValueError('core empty plan lacks its capture id')
        object.__setattr__(self, 'pages', tuple(tuple(page) for page in self.pages))
        _check_columns(self.natural_keys)
        _check_columns(self.scope_columns)
        self._check_rows()
        # The plan keeps the rows it validated, and keeps them as validated:
        # the caller's dictionaries stay mutable, hashing and writing must see
        # this content and nothing else.
        object.__setattr__(self, 'rows', tuple(_Row(row) for row in self.rows))
        self._check_pages()
        self._check_row_evidence()
        self._check_entity_rows()
        clock = _timestamp(self.captured_at)
        if self.pages:
            # The snapshot is as fresh as its newest walked page, rowless or not.
            if clock != max(_timestamp(page[2]) for page in self.pages):
                raise ValueError('core captured_at must equal the newest walked page')
        if self.rows:
            newest_at, capture_id = max(
                (_timestamp(row['captured_at']), row['source_capture_id']) for row in self.rows
            )
            if clock < newest_at or (clock != newest_at and not self.pages):
                raise ValueError('core captured_at must equal the newest row capture')
            if self.capture_id and self.capture_id != capture_id:
                raise ValueError('core capture_id must equal the newest row capture id')
            object.__setattr__(self, 'capture_id', capture_id)
        if not self.rows and self.pages:
            # A snapshot without rows carries the clock of its newest page
            # and names that page: its receipt pairs a capture with its own
            # clock.
            # The same tie-break as the adapter: the newest clock, then the
            # highest capture id.
            if self.capture_id != max(
                    self.pages, key=lambda page: (_timestamp(page[2]), page[1]))[1]:
                raise ValueError('core rowless snapshot must name its newest page')
        evidence_map = dict(self.evidence)
        for column in ('raw_capture_id', 'source_capture_id'):
            if evidence_map.get(column, self.capture_id) != self.capture_id:
                raise ValueError('core plan evidence names a different capture')

    def _multi_page(self) -> bool:
        return self.write_mode == 'replace' and self.entity in _MULTI_PAGE_REPLACE_ENTITIES

    def response_evidence(self) -> dict[str, tuple]:
        """Every capture the plan rests on and the one response it names.

        ``capture id -> (source_url, source_body_hash, captured_at)``.
        """
        if self.pages:
            return {page[1]: (page[0], page[3], _timestamp(page[2])) for page in self.pages}
        if self.rows:
            row = self.rows[0]
            return {row['source_capture_id']: (
                row['source_url'], row['source_body_hash'], _timestamp(row['captured_at']))}
        evidence = dict(self.evidence)
        return {self.capture_id: (
            evidence.get('source_url'), evidence.get('source_body_hash'),
            _timestamp(self.captured_at))}

    def _check_entity_shape(self) -> None:
        """The plan is the registered entity's, in its registered shape.

        A plan reaches the writer from ``plan_for_outcome`` or from a journal
        descriptor. Neither may decide the table, the mode, the keys, the
        scope or the DDL of an entity on its own: that is what lets a
        reconstructed descriptor turn a merge lane into a replacement.
        """
        contract = _entity_registry(self.entity)
        if (self.table != contract['table'] or self.write_mode != contract['write_mode']
                or self.natural_keys != contract['natural_keys']
                or self.scope_columns != contract['scope_columns'] or self.ddl != contract['ddl']):
            raise ValueError('core plan departs from the entity contract: ' + self.entity)

    def _check_entity_rows(self) -> None:
        """Rows, verdicts and page evidence follow the entity's contract.

        The same policy that certifies an outcome certifies a plan: rows are
        exactly the entity's columns, the verdict agrees with the rows, a
        proof belongs to an absence only, and a snapshot is a walk from the
        scope's first page.
        """
        from scrapers.transfermarkt import core

        columns = set(core.CORE_COLUMNS[self.entity])
        if any(row.keys() != columns for row in self.rows):
            raise ValueError("core plan rows are not the entity's column set: " + self.entity)
        if not core._status_matches_rows(self.entity, self.status, self.rows):
            raise ValueError('core plan status contradicts its rows: ' + self.entity)
        if self.proof and self.status not in _PROOF_STATUSES:
            raise ValueError('core plan proof is unexpected beside rows')
        scope = dict(zip(self.scope_columns, self.scope_values, strict=True))
        core._check_pages_against_scope(self.entity, scope, self.pages)
        # A journal descriptor has no SourceCapture body. Its evidence (or
        # the row lineage of early populated descriptors) still names the route.
        evidence = dict(self.evidence)
        first = self.rows[0] if self.rows else evidence
        endpoint = evidence.get('source_endpoint', first['source_endpoint'])
        urls = {page[0] for page in self.pages} | {row['source_url'] for row in self.rows}
        urls.add(evidence.get('source_url', first['source_url']))
        for url in urls:
            core._check_scope_against_capture(self.entity, scope, SimpleNamespace(url=url, endpoint=endpoint), rows=self.rows)
        if self.entity == 'club_value_observations' and any(
                row['competition_id'] != core._club_value_competition(row['source_url'])
                for row in self.rows):
            raise core.CoreParseError('row_scope_mismatch')

    def _check_pages(self) -> None:
        if not self.pages:
            # Without its page evidence a snapshot proves none of the pages
            # it did not walk: a terminal page would replace the whole scope.
            if self._multi_page():
                raise ValueError('core multi-page replacement requires its page manifest')
            return
        if not self._multi_page():
            raise ValueError('core page evidence belongs to a multi-page replacement snapshot')
        seen = set()
        captures = set()
        for url, capture_id, clock, body_hash, next_url in self.pages:
            # Each predicate on its own: inside all(...) a truthy map object
            # would stand in for the checks after it.
            if not all(map(_nonempty, (url, capture_id, clock, body_hash))):
                raise ValueError('core page evidence needs distinct pages with url, capture and clock')
            if url in seen or capture_id in captures:
                raise ValueError('core page evidence needs distinct pages with url, capture and clock')
            # A page clock is stated one way only, like the clock of a row.
            if (not fullmatch(r'[0-9a-f]{64}', body_hash) or not isinstance(next_url, str)
                    or clock != _canonical_clock(clock)):
                raise ValueError('core page evidence needs distinct pages with url, capture and clock')
            seen.add(url)
            captures.add(capture_id)
        # The manifest is the walk. A page that leads on to a page the
        # manifest does not hold, or a last page that still leads somewhere,
        # is a part of a walk offered as the whole edition.
        if any(page[4] != (self.pages[index + 1][0] if index + 1 < len(self.pages) else '')
               for index, page in enumerate(self.pages)):
            raise ValueError('core page evidence is not one walk from its first to its last page')
        # A row carries the whole lineage of one page of the snapshot: URL,
        # capture, clock and body hash.
        lineage = {page[:4] for page in self.pages}
        if any((row['source_url'], row['source_capture_id'], row['captured_at'],
                row['source_body_hash']) not in lineage
               or row['raw_capture_id'] != row['source_capture_id'] for row in self.rows):
            raise ValueError(
                'core row lineage differs: rows must come from a page of the snapshot evidence')

    def _check_row_evidence(self) -> None:
        """A row carries the evidence its plan names.

        Without a page manifest the plan's evidence is the one response
        behind every row; a snapshot's evidence describes the run its rows
        share, each page being compared with the manifest instead.
        """
        if not self.rows:
            return
        evidence = dict(self.evidence)
        columns = ['source_endpoint', 'scope_id', 'cycle_id']
        if not self.pages:
            columns += ['source_url', 'source_body_hash']
        else:
            # A snapshot's evidence describes the capture the plan names:
            # the receipt may not state another page's URL or body.
            named = next((page for page in self.pages if page[1] == self.capture_id), None)
            for column, index in (('source_url', 0), ('raw_capture_id', 1),
                                  ('source_capture_id', 1), ('source_body_hash', 3)):
                if (named is not None and evidence.get(column) is not None
                        and evidence[column] != named[index]):
                    raise ValueError('core plan evidence differs from its page evidence')
        for column in columns:
            if evidence.get(column) is not None and any(
                    column in row and row[column] != evidence[column] for row in self.rows):
                raise ValueError('core row lineage differs from the plan evidence')

    def readback_sql(self) -> tuple[str, tuple]:
        """Parameterised physical read-back predicate for this plan.

        A replace plan owns its whole scope, so the scope predicate is the
        read-back. A merge plan owns exactly its capture's rows inside the
        scope: earlier captures keep their rows there. Scope plus
        ``source_capture_id`` keeps every bound parameter varchar, so date
        and timestamp key columns never receive string casts.
        """
        predicate = self.scope_sql()
        params = list(self.scope_values)
        if self.write_mode == 'merge':
            predicate += ' AND source_capture_id = ?'
            params.append(self.capture_id)
        return predicate, tuple(params)

    def _check_rows(self) -> None:
        keys = set(self.natural_keys) | set(self.scope_columns)
        required = keys | _REQUIRED_ROW_COLUMNS
        seen = set()
        pages = {}
        first = None
        column_types = {}
        shared = _RUN_COLUMNS if self._multi_page() else _RESPONSE_COLUMNS
        declared = _ddl_columns(self.ddl)
        timestamps = [column for column, kind in declared.items() if kind.startswith('timestamp')]
        for row in self.rows:
            if not isinstance(row, Mapping):
                raise ValueError('core plan row must be a mapping')
            _check_columns(row)
            if missing := required.difference(row):
                raise ValueError(f'core plan row is missing columns: {sorted(missing)}')
            if any(value is not None and not isinstance(value, (int, float, str)) for value in row.values()):
                raise ValueError('core plan row values must be strings, numbers or null')
            if any(type(value) is int and not -2 ** 63 <= value < 2 ** 63 for value in row.values()):
                # The bigint column cannot hold it; refuse it before anything
                # is staged.
                raise ValueError('core plan row integer exceeds the bigint range')
            for column in timestamps:
                value = row.get(column)
                # A clock is stated one way only: the engine reads several
                # spellings of one moment, and a key cell is compared as text.
                if value is not None and value != _canonical_clock(value):
                    raise ValueError(f'core plan row timestamp is not canonical: {column}')
            if ('observed_at' in self.natural_keys and row.get('observed_at') is not None
                    and _timestamp(row['observed_at']) != _timestamp(row['captured_at'])):
                raise ValueError('core observation clock must equal its capture clock')
            for column, value in row.items():
                kind = type(value) if value is not None else None
                if kind and column_types.setdefault(column, kind) != kind:
                    raise ValueError(f'core plan column mixes value types: {column}')
            for column, value in row.items():
                if (value is not None and column in declared
                        and not _value_has_type(declared[column], value)):
                    raise ValueError(f'core plan value does not match its column type: {column}')
            if any(row[col] in ('', None) for col in required):
                raise ValueError('core plan row has empty lineage, key or capture columns')
            if any(str(row[col]) != str(value) for col, value in zip(self.scope_columns, self.scope_values)):
                raise ValueError('core plan row is outside its replacement scope')
            if not _nonempty(row['source_capture_id']):
                raise ValueError('core plan row has invalid source_capture_id')
            # The batch is derived from the run and the ingestion clock is
            # the extraction clock: a row cannot carry another run's.
            if (row['_batch_id'] != _batch_id_for_run(row['run_id'])
                    or row['_ingested_at'] != row['extracted_at']
                    or row['extracted_at'] != _canonical_clock(row['extracted_at'])):
                raise ValueError('core plan row disagrees with its run')
            if row['raw_capture_id'] != row['source_capture_id']:
                # One response has one identity: a row never names two captures.
                raise ValueError('core row names two captures: raw_capture_id differs from source_capture_id')
            if first is None:
                first = row
            # Every row carries the lineage of the response (the run, for a
            # snapshot) alike: the receipt names one capture for them all.
            elif any(column in first and row.get(column) != first[column] for column in shared):
                raise ValueError('core plan rows must share one source response')
            if not self._multi_page() and row['source_capture_id'] != self.rows[0]['source_capture_id']:
                raise ValueError('core plan rows must share one source_capture_id')
            if self._multi_page():
                page = (row['source_capture_id'], row['captured_at'])
                if pages.setdefault(row['source_url'], page) != page:
                    raise ValueError('core snapshot allows one capture per source page')
            key = tuple(row[col] for col in self.natural_keys)
            if key in seen:
                raise ValueError('duplicate core natural key')
            seen.add(key)

    @property
    def full_table(self) -> str:
        """Return the qualified Bronze table name."""
        return 'iceberg.bronze.' + self.table

    def scope_sql(self) -> str:
        """Return the predicate bound by scope_values in order."""
        return ' AND '.join(f'{col} = ?' for col in self.scope_columns)

    def scope_filter_sql(self) -> str:
        """Return the scope predicate as inline SQL for the writer's filter.

        The base writer takes a delete filter as SQL text. Column names are
        validated identifiers and scope values non-empty strings, quoted the
        way the donor renders its partition filters.
        """
        if any(not _nonempty(value) for value in self.scope_values):
            raise ValueError('core scope values must be non-empty strings')
        return ' AND '.join(
            f"{col} = '{value.replace(chr(39), chr(39) * 2)}'"
            for col, value in zip(self.scope_columns, self.scope_values))

    def plan_sha256(self) -> str:
        """Hash the logical plan independently of row order.

        The capture clock, write mode and observation status belong to the
        identity: two empty captures of one scope at different times are
        different plans, not one reusable acknowledgement. So is the capture
        of a rowless plan, which has no row to name it.
        """
        plan = {
            'entity': self.entity, 'table': self.table, 'natural_keys': self.natural_keys,
            'scope': list(zip(self.scope_columns, self.scope_values)),
            'write_mode': self.write_mode, 'captured_at': self.captured_at,
            'status': self.status, 'status_reason': self.status_reason, 'proof': self.proof,
            'rows': _sorted_rows(self.rows, self.natural_keys),
        }
        if self.pages:
            plan['pages'] = self.pages
        if not self.rows:
            plan['capture'] = {'capture_id': self.capture_id, 'evidence': self.evidence}
        return _digest(plan)


_MULTI_CAPTURE_MERGE_ENTITIES = frozenset({
    'rumour_observations', 'referee_aggregate_observations', 'club_value_observations',
}) | section_catalog.PAGED_ENTITIES


_PAGE_OWNED_ROWS_ENTITIES = frozenset({'referee_aggregate_observations'})


_OBSERVATION_CLOCK_ENTITIES = _PAGE_OWNED_ROWS_ENTITIES | {
    'player_attribute_observations', 'player_contract_observations',
} | section_catalog.CLOCK_ENTITIES


_CAPTURE_KEY_COLUMNS = frozenset({'observed_at', 'source_capture_id'})


_RUN_COLUMNS = (
    'source_endpoint', 'scope_id', 'cycle_id', 'run_id', 'universe_version', 'extracted_at',
)


_RESPONSE_COLUMNS = ('captured_at', 'source_url', 'source_body_hash', *_RUN_COLUMNS)


_MULTI_PAGE_REPLACE_ENTITIES = frozenset({'attendance_observations'})


def _capture_pinned(plan: NativeWritePlan) -> bool:
    """A merge lane whose natural key names its own capture."""
    return plan.write_mode == 'merge' and bool(_CAPTURE_KEY_COLUMNS.intersection(plan.natural_keys))


def _scope_json(plan: NativeWritePlan) -> str:
    return _canonical(
        list(zip(plan.scope_columns, plan.scope_values))).decode()


def _receipt_id(plan_hash: str, run_id: str, digest: str) -> str:
    return 'tm-core-receipt-' + sha256(
        (plan_hash + run_id + digest).encode('utf-8')).hexdigest()[:32]


_LINEAGE_ONLY_COLUMNS = frozenset({'run_id', '_batch_id', '_ingested_at', 'extracted_at', 'cycle_id'})


_PAGE_LINEAGE = {
    6: _LINEAGE_ONLY_COLUMNS - {'cycle_id'},
    7: _LINEAGE_ONLY_COLUMNS,
    8: _LINEAGE_ONLY_COLUMNS | {'scope_id', 'universe_version'},
}


def _page_digest(plan, page, rows, version=8, lineage=None):
    ordered = _sorted_rows(rows, plan.natural_keys)
    if version == 8:
        from scrapers.transfermarkt import core

        columns = (*core._BUSINESS_COLUMNS[plan.entity], 'observation_status', 'status_reason')
        facts = [{column: row[column] for column in columns} for row in ordered]
        return _digest({'response': page, 'rows': facts})
    ignored = _PAGE_LINEAGE[version]
    lineage = lineage or {}
    facts = [{col: lineage.get(col, value) for col, value in row.items() if col not in ignored}
             for row in ordered]
    return _digest(facts)


def _source_page_key(plan, url):
    if not plan._multi_page():
        return url
    from scrapers.transfermarkt import core, sections

    scope = dict(zip(plan.scope_columns, plan.scope_values, strict=True))
    core._check_scope_against_capture(plan.entity, scope, SimpleNamespace(url=url, endpoint='attendance'))
    return scope['competition_id'], scope['edition_id'], sections._attendance_page_number(url)


def _entity_registry(entity: str) -> dict:
    """The registered contract of one core entity.

    ``core`` loads this module lazily when it plans an outcome, and a plan
    loads ``core`` lazily when it is validated: neither imports the other at
    module load.
    """
    from scrapers.transfermarkt import core

    if entity not in core.CORE_ENTITIES:
        raise ValueError('invalid core entity: ' + str(entity))
    return {'table': core.CORE_TABLES[entity], 'write_mode': core.CORE_WRITE_MODES[entity],
            'natural_keys': core.CORE_NATURAL_KEYS[entity],
            'scope_columns': core.CORE_SCOPE_COLUMNS[entity], 'ddl': core.core_ddl(entity)}


def _value_has_type(kind: str, value) -> bool:
    """Whether a row value has the Python form of its declared SQL column.

    A plan carries text, integers, finite doubles, booleans or null. The engine would store
    something else than the plan states for any other combination: text in
    a numeric column is cast on the way in and reads back as a number.
    """
    if kind.startswith(('bigint', 'integer', 'smallint', 'tinyint')):
        return type(value) is int
    if kind.startswith('boolean'):
        return type(value) is bool
    if kind == 'double':
        return type(value) is float and math.isfinite(value)
    if kind.startswith(('real', 'decimal', 'float')):
        return False
    if kind.startswith('date'):
        # The engine casts the text to a calendar date: it has to be one.
        if not isinstance(value, str):
            return False
        try:
            return date.fromisoformat(value).isoformat() == value
        except ValueError:
            return False
    return isinstance(value, str)


def _canonical_clock(value) -> str | None:
    """The one spelling of a moment: UTC ISO text with microseconds.

    None for anything a plan may not carry as a clock: not text, or text
    that is not a timestamp. The caller's own comparison refuses it.
    """
    if not isinstance(value, str):
        return None
    try:
        return _timestamp(value).isoformat(timespec='microseconds')
    except ValueError:
        return None


def _key_cells(values, columns=()) -> tuple:
    cells = []
    for index, value in enumerate(values):
        # An engine returns a clock as a datetime, a plan holds it as text;
        # both are compared as the moment they name, never as spelling.
        if index < len(columns) and columns[index].endswith('_at') and isinstance(value, str):
            value = _canonical_clock(value) or value
        cells.append(_canonical_cell(value))
    return tuple(cells)


def _canonical_cell(value) -> Any:
    if isinstance(value, bool):
        # Engines return booleans differently (0/1, True/False); the
        # canonical comparison form is an integer.
        return int(value)
    if isinstance(value, datetime):
        return _timestamp(value).isoformat(timespec='microseconds')
    if value is None or isinstance(value, int):
        return value
    return str(value)


def _proof_from_rows(plan, persisted, committed_at):
    status_counts = Counter()
    for row in persisted:
        if 'observation_status' in row:
            status = row['observation_status']
            status_counts['null' if status is None else str(status)] += 1
    proof = {
        'entity': plan.entity, 'table': plan.table, 'rows': len(persisted),
        'physical_hash': _digest(_sorted_rows(persisted, plan.natural_keys)),
        'expected_rows': len(plan.rows), 'status_counts': dict(status_counts),
    }
    if plan.write_mode == 'replace':
        proof.update(scope_values_json=_scope_json(plan), captured_at=plan.captured_at)
        if committed_at is not None:
            url, body, _ = plan.response_evidence()[plan.capture_id]
            proof.update(committed_at=committed_at, source_capture_id=plan.capture_id,
                         source_url=url, source_body_hash=body)
    return proof


def _plan_receipt(plan, proof, plan_hash, digest, run_id, universe_version,
                  batch, committed_at) -> dict:
    first = {**dict(plan.evidence)}
    # The snapshot clock is its newest walked page; the receipt names one
    # capture and carries that capture's own clock (the same clock whenever
    # a single captured page is the whole plan).
    captured_at = plan.captured_at
    if plan.rows:
        row = next(row for row in plan.rows if row['source_capture_id'] == plan.capture_id)
        captured_at = row['captured_at']
        # The validated evidence is what the receipt names; a row only
        # supplies what the evidence does not carry.
        first.update({column: value for column, value in row.items() if column not in first})
    evidence = {
        col: first.get(col, '') for col in (
            'scope_id', 'cycle_id', 'source_capture_id', 'source_body_hash',
            'parser_revision', 'schema_revision',
        )
    }
    # Bind the receipt to this bundle: the same plan committed inside a
    # different bundle gets its own append-only receipt, never an UPDATE
    # that would contradict the earlier immutable acknowledgement.
    return {
        **evidence, 'receipt_id': _receipt_id(plan_hash, run_id, digest),
        'target_table': plan.full_table, 'entity': plan.entity,
        'run_id': run_id, 'universe_version': universe_version,
        'natural_key_columns_json': _canonical(plan.natural_keys).decode(),
        'replace_key_columns_json': _canonical(plan.scope_columns).decode(),
        'scope_values_json': _canonical(
            list(zip(plan.scope_columns, plan.scope_values))).decode(),
        'expected_rows': proof['expected_rows'], 'row_count': proof['rows'],
        'status_counts_json': _canonical(proof['status_counts']).decode(),
        'observation_status': plan.status, 'status_reason': plan.status_reason,
        'status_proof': plan.proof,
        'plan_sha256': plan_hash, 'physical_hash': proof['physical_hash'],
        'committed_batch': batch, 'committed_at': committed_at, 'captured_at': captured_at,
    }


def validate_run_plans(plans) -> None:
    """The cross-plan contract of a set of plans.

    One entity may appear in several plans (one club per memberships plan);
    a natural key and a replacement scope are each owned by one plan. It is
    checked for a bundle before it is journalled, and for every bundle of a
    run before the first of them mutates anything: a collision between two
    targets must not surface after the first one has committed.
    """
    seen = set()
    scopes = set()
    identities = set()
    owners = {}
    captures = {}
    for plan in plans:
        # The same plan twice is one acknowledgement asked for twice, a
        # rowless one included: it has no key and no scope to compare.
        identity = plan.plan_sha256()
        if identity in identities:
            raise ValueError('duplicate core receipt identity across plans')
        identities.add(identity)
        for row in plan.rows:
            key = (plan.table, tuple(row[col] for col in plan.natural_keys))
            if key in seen:
                raise ValueError('duplicate core natural key across plans')
            seen.add(key)
        if plan.write_mode == 'replace':
            scope = (plan.table, plan.scope_values)
            if scope in scopes:
                raise ValueError('duplicate core replacement scope across plans')
            scopes.add(scope)
        # One capture of one scope is owned by one plan, and a capture id
        # names one response across the whole run: plans that are valid on
        # their own may still contradict each other about a capture.
        owner = (plan.table, plan.scope_values, plan.capture_id)
        evidence = None if plan.rows else (plan.status, plan.status_reason, plan.proof)
        clocks, previous = owners.setdefault(owner, (set(), evidence))
        if clocks and (plan.entity not in _OBSERVATION_CLOCK_ENTITIES
                       or previous != evidence or plan.captured_at in clocks):
            raise ValueError('duplicate core capture across plans')
        clocks.add(plan.captured_at)
        for capture_id, (_url, body, _clock) in plan.response_evidence().items():
            if captures.setdefault(capture_id, body) != body:
                raise ValueError('duplicate core capture evidence across plans')


def _validate_bundle(plans, run_id, universe_version, committed_at) -> None:
    if not plans:
        raise ValueError('core bundle requires at least one plan')
    if not all((run_id, universe_version, committed_at)):
        raise ValueError('core run_id, universe_version and committed_at must be non-empty')
    _timestamp(committed_at)
    validate_run_plans(plans)


def _ddl_columns(ddl: str) -> dict[str, str]:
    """Column names and types declared by a plan's CREATE TABLE statement."""
    head = ddl.split('WITH', 1)[0]
    body = head[head.index('(') + 1:head.rindex(')')]
    parts, current, depth = [], '', 0
    for char in body:
        if char == '(':
            depth += 1
        elif char == ')':
            depth -= 1
        if char == ',' and depth == 0:
            parts.append(current)
            current = ''
        else:
            current += char
    parts.append(current)
    columns = {}
    for part in parts:
        declared = fullmatch(r'\s*([A-Za-z_][A-Za-z0-9_]*)\s+(.+?)\s*', part, re.S)
        if declared:
            columns[declared[1]] = declared[2].replace(' ', '').lower()
    return columns


def _batch_id_for_run(run_id: str) -> str:
    """The batch printed on the rows; the receipt must name the same one."""
    return 'tm-core-batch-' + sha256(run_id.encode('utf-8')).hexdigest()[:32]


def _bundle_identity(plans, run_id: str) -> tuple[list[str], str]:
    """The plan hashes and the bundle digest a commit is acknowledged under."""
    plan_hashes = [plan.plan_sha256() for plan in plans]
    return plan_hashes, _digest({'plans': plan_hashes, 'run_id': run_id})
