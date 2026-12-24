"""Reusable Charter §8 fast Silver runner across all sources (#2676, #2723).

Design goals:
1. Slotless Charter §8 execution: atomic ``CREATE OR REPLACE TABLE`` for
   unpartitioned/reference tables (with ``_stage`` bucketing when ``buckets > 1``)
   and dirty-partition incremental ``DELETE`` + ``INSERT`` in cross-partition
   waves for partitioned tables, with automatic OOM split-in-half fallback.
2. Native per-source Trino auth (``src_<source>`` + ``TRINO_SRC_<SOURCE>_PASSWORD``)
   without touching ``os.environ`` or sealed ``dags/utils/silver_tasks.py``.
3. 24/7 lightweight admission outside maintenance blackout windows
   (daily ``02:45–05:00 UTC``, Sunday ``19:15–22:30 UTC``) with 15s cached load
   probing, plus shared 1-slot Airflow pool ``silver_compute``.

Kept free of top-level ``airflow``, ``trino``, and ``scrapers`` imports so
standalone unit tests and offline checks can import it directly by path.
"""
from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta, timezone
from math import floor
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

_LOG = logging.getLogger(__name__)

SILVER_COMPUTE_POOL = 'silver_compute'
DEFAULT_MAX_PARTITIONS_PER_BATCH = 30
MAX_PARTITIONS_PER_BATCH_CAP = 50
DEFAULT_MIN_COMPLETENESS_RATIO = 0.95

SILVER_SESSION_PROPERTIES: dict[str, str] = {
    'query_max_memory': '3GB',
    'query_max_total_memory': '5GB',
    'query_max_run_time': '30m',
    'enable_dynamic_filtering': 'false',
    'task_concurrency': '4',
    'task_max_writer_count': '4',
    'scale_writers': 'false',
    'min_hash_partition_count_for_write': '4',
    'redistribute_writes': 'false',
}

DAILY_BLACKOUT_START_UTC = time(2, 45)
DAILY_BLACKOUT_END_UTC = time(5, 0)
WEEKLY_BLACKOUT_WEEKDAY = 6  # Sunday
WEEKLY_BLACKOUT_START_UTC = time(19, 15)
WEEKLY_BLACKOUT_END_UTC = time(22, 30)

LOAD_SQL = """SELECT count(*) FROM system.runtime.queries
WHERE state = 'RUNNING'
AND strpos(query, 'silver_core_admission_probe') = 0
/* silver_core_admission_probe */"""

_MEMORY_ERROR = re.compile(
    r'EXCEEDED_LOCAL_MEMORY_LIMIT|EXCEEDED_GLOBAL_MEMORY_LIMIT|exceeded .*memory limit', re.I,
)
_SOURCE_RE = re.compile(r'^[a-z][a-z0-9_]*$')
_IDENT_RE = re.compile(r'^[a-zA-Z_][a-zA-Z0-9_]*$')
_CATALOG_SCHEMA_RE = re.compile(r'^[a-z0-9_]+\.[a-z0-9_]+$')
_QUALIFIED_RE = re.compile(r'^[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+$')

Signal = tuple[str, int]  # (signal_hash_or_stamp, signal_rows)


class SilverAdmissionClosed(RuntimeError):
    """Raised when Trino is busy or in a maintenance blackout window."""


def _next_blackout_start_utc(utc_now: datetime) -> datetime:
    day = utc_now.date()
    daily_dt = datetime.combine(day, DAILY_BLACKOUT_START_UTC, timezone.utc)
    if utc_now >= daily_dt:
        daily_dt = datetime.combine(day + timedelta(days=1), DAILY_BLACKOUT_START_UTC, timezone.utc)

    days_until_sun = (WEEKLY_BLACKOUT_WEEKDAY - utc_now.weekday()) % 7
    sun_dt = datetime.combine(day + timedelta(days=days_until_sun), WEEKLY_BLACKOUT_START_UTC, timezone.utc)
    if utc_now >= sun_dt:
        sun_dt = datetime.combine(
            day + timedelta(days=days_until_sun + 7), WEEKLY_BLACKOUT_START_UTC, timezone.utc,
        )
    return min(daily_dt, sun_dt)


def remaining_budget_seconds(
    now: datetime,
    *,
    allowed_window_utc: tuple[time, time] | None = None,
) -> int:
    """Return max safe statement seconds (<= 1800) before next blackout or window end."""
    if now.tzinfo is None:
        raise ValueError('admission requires a timezone-aware clock')
    utc = now.astimezone(timezone.utc)
    t = utc.time()

    if DAILY_BLACKOUT_START_UTC <= t < DAILY_BLACKOUT_END_UTC:
        raise SilverAdmissionClosed('Silver blocked during daily maintenance blackout 02:45–05:00 UTC')
    if utc.weekday() == WEEKLY_BLACKOUT_WEEKDAY and WEEKLY_BLACKOUT_START_UTC <= t < WEEKLY_BLACKOUT_END_UTC:
        raise SilverAdmissionClosed('Silver blocked during weekly maintenance blackout Sun 19:15–22:30 UTC')

    deadlines = [_next_blackout_start_utc(utc)]
    if allowed_window_utc is not None:
        win_start, win_end = allowed_window_utc
        if win_start == win_end:
            raise ValueError('allowed_window_utc start and end must differ')
        if win_start < win_end:
            if not (win_start <= t < win_end):
                raise SilverAdmissionClosed(f'Silver outside allowed UTC window {win_start}–{win_end}')
            deadlines.append(datetime.combine(utc.date(), win_end, timezone.utc))
        else:
            if not (t >= win_start or t < win_end):
                raise SilverAdmissionClosed(f'Silver outside allowed UTC window {win_start}–{win_end}')
            end_date = utc.date() if t < win_end else utc.date() + timedelta(days=1)
            deadlines.append(datetime.combine(end_date, win_end, timezone.utc))

    remaining = floor((min(deadlines) - utc).total_seconds())
    if remaining < 1:
        raise SilverAdmissionClosed('Silver window has less than one second left')
    return min(1800, remaining)


class SilverAdmissionCursor:
    """Blackout-aware DB-API cursor wrapper with TTL-cached Trino load probing."""

    def __init__(
        self,
        cursor,
        *,
        now: Callable[[], datetime] | None = None,
        probe_ttl_seconds: float = 15.0,
        max_foreign_running: int = 5,
        allowed_window_utc: tuple[time, time] | None = None,
    ) -> None:
        ttl = float(probe_ttl_seconds)
        if not math.isfinite(ttl) or ttl < 0:
            raise ValueError('probe_ttl_seconds must be a finite number >= 0')
        if int(max_foreign_running) < 0:
            raise ValueError('max_foreign_running must be >= 0')
        self._cursor = cursor
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._probe_ttl_seconds = ttl
        self._max_foreign_running = int(max_foreign_running)
        self._allowed_window_utc = allowed_window_utc
        self._last_probe_at: datetime | None = None
        self._last_set_timeout: int | None = None

    def _timeout(self) -> int:
        seconds = remaining_budget_seconds(
            self._now(), allowed_window_utc=self._allowed_window_utc,
        ) - 5
        if seconds < 1:
            raise SilverAdmissionClosed('Silver has no query budget after transport reserve')
        self._cursor.execute(f"SET SESSION query_max_run_time = '{seconds}s'")
        self._cursor.fetchall()
        if seconds > remaining_budget_seconds(
            self._now(), allowed_window_utc=self._allowed_window_utc,
        ):
            raise SilverAdmissionClosed('Silver timeout setup consumed its transport reserve')
        return seconds

    def execute(self, sql: str, *args: Any, **kwargs: Any):
        current = self._now()
        rem = remaining_budget_seconds(current, allowed_window_utc=self._allowed_window_utc)
        need_probe = (
            self._probe_ttl_seconds <= 0
            or self._last_probe_at is None
            or current < self._last_probe_at
            or (current - self._last_probe_at).total_seconds() >= self._probe_ttl_seconds
        )
        if need_probe:
            self._last_probe_at = None
            self._last_set_timeout = None
            self._timeout()
            self._cursor.execute(LOAD_SQL)
            rows = self._cursor.fetchall()
            if (
                len(rows) != 1
                or len(rows[0]) != 1
                or type(rows[0][0]) is not int
                or rows[0][0] < 0
            ):
                raise SilverAdmissionClosed('Silver load probe returned no reliable count')
            if rows[0][0] > self._max_foreign_running:
                raise SilverAdmissionClosed(
                    f'Silver busy: {rows[0][0]} foreign RUNNING queries (> {self._max_foreign_running})'
                )
            probe_time = self._now()
            seconds = self._timeout()
            if seconds > remaining_budget_seconds(
                self._now(), allowed_window_utc=self._allowed_window_utc,
            ):
                raise SilverAdmissionClosed('Silver query budget expired before submission')
            self._last_probe_at = probe_time
            self._last_set_timeout = seconds
            return self._cursor.execute(sql, *args, **kwargs)

        if rem - 5 < 1:
            raise SilverAdmissionClosed('Silver has no query budget after transport reserve')
        if self._last_set_timeout is None or self._last_set_timeout > rem - 5:
            seconds = self._timeout()
            if seconds > remaining_budget_seconds(
                self._now(), allowed_window_utc=self._allowed_window_utc,
            ):
                raise SilverAdmissionClosed('Silver query budget expired before submission')
            self._last_set_timeout = seconds
        return self._cursor.execute(sql, *args, **kwargs)

    def fetchall(self):
        return self._cursor.fetchall()

    def fetchone(self):
        return self._cursor.fetchone()


def source_trino_credentials(source: str) -> tuple[str, str]:
    """Return ``(src_<source>, password)`` from env; fail closed if missing."""
    clean = source.strip().lower()
    if not _SOURCE_RE.fullmatch(clean):
        raise ValueError(f'invalid source identifier: {source!r}')
    env_var = f'TRINO_SRC_{clean.upper()}_PASSWORD'
    password = os.environ.get(env_var, '')
    if not password:
        raise RuntimeError(f'{clean} Silver requires non-empty {env_var}')
    return f'src_{clean}', password


@contextmanager
def silver_trino_cursor(
    source: str,
    *,
    catalog: str = 'iceberg',
    session_properties: Mapping[str, str] | None = None,
    probe_ttl_seconds: float = 15.0,
    max_foreign_running: int = 5,
    allowed_window_utc: tuple[time, time] | None = None,
    now: Callable[[], datetime] | None = None,
) -> Iterator[SilverAdmissionCursor]:
    """Open an authenticated ``src_<source>`` Trino cursor wrapped in ``SilverAdmissionCursor``."""
    import trino

    user, password = source_trino_credentials(source)
    props = {**SILVER_SESSION_PROPERTIES, **(session_properties or {})}
    conn = trino.dbapi.connect(
        host=os.environ.get('TRINO_HOST', 'trino'),
        port=int(os.environ.get('TRINO_PORT', '8443')),
        user=user,
        catalog=catalog,
        http_scheme='https',
        auth=trino.auth.BasicAuthentication(user, password),
        verify=False,
        source=f'{source.strip().lower()}:silver',
        session_properties=props,
    )
    try:
        yield SilverAdmissionCursor(
            conn.cursor(),
            now=now,
            probe_ttl_seconds=probe_ttl_seconds,
            max_foreign_running=max_foreign_running,
            allowed_window_utc=allowed_window_utc,
        )
    finally:
        conn.close()


@dataclass(frozen=True)
class SilverTableSpec:
    """Declarative specification for one Charter §8 Silver table."""

    table_name: str
    sql_file: str
    partition_columns: tuple[str, ...] = ()
    natural_key: tuple[str, ...] = ()
    signal_sources: tuple[str, ...] = ()
    bucket_column: str | None = None
    buckets: int = 1
    bucket_type: str = 'bigint'
    partition_types: Mapping[str, str] = field(default_factory=dict)
    bronze_partition_columns: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not _IDENT_RE.fullmatch(self.table_name):
            raise ValueError(f'invalid table_name: {self.table_name!r}')
        for attr in ('partition_columns', 'bronze_partition_columns', 'natural_key', 'signal_sources'):
            val = getattr(self, attr)
            if isinstance(val, (str, bytes)):
                raise TypeError(f'{attr} must be a sequence of column names, not str')
            object.__setattr__(self, attr, tuple(val))
        for col in self.partition_columns:
            if not _IDENT_RE.fullmatch(col):
                raise ValueError(f'invalid partition column: {col!r}')
        for col in self.bronze_partition_columns:
            if not _IDENT_RE.fullmatch(col):
                raise ValueError(f'invalid bronze partition column: {col!r}')
        if self.bronze_partition_columns and len(self.bronze_partition_columns) != len(self.partition_columns):
            raise ValueError('bronze_partition_columns must match partition_columns length')
        for col in self.natural_key:
            if not _IDENT_RE.fullmatch(col):
                raise ValueError(f'invalid natural_key column: {col!r}')
        if isinstance(self.buckets, bool):
            raise TypeError('buckets must be an integer >= 1, not bool')
        buckets = int(self.buckets)
        if buckets < 1:
            raise ValueError('buckets must be >= 1')
        object.__setattr__(self, 'buckets', buckets)
        btype = str(self.bucket_type).strip().lower()
        if btype not in ('bigint', 'int', 'integer', 'smallint', 'varchar'):
            raise ValueError(f'unsupported bucket_type: {self.bucket_type!r}')
        object.__setattr__(self, 'bucket_type', btype)
        if buckets > 1:
            if self.partition_columns:
                raise ValueError('buckets > 1 is supported only for unpartitioned tables')
            if not self.bucket_column or not _IDENT_RE.fullmatch(self.bucket_column):
                raise ValueError('buckets > 1 requires a valid bucket_column')
        norm_types: dict[str, str] = {}
        part_set = set(self.partition_columns)
        for col, typ in dict(self.partition_types).items():
            if col not in part_set:
                raise ValueError(f'partition_types references unknown column {col!r}')
            norm_typ = str(typ).strip().lower()
            if norm_typ not in ('varchar', 'bigint', 'int', 'integer', 'smallint'):
                raise ValueError(f'unsupported partition type {typ!r} for column {col!r}')
            norm_types[col] = norm_typ
        object.__setattr__(self, 'partition_types', norm_types)


@dataclass(frozen=True)
class SilverSourceConfig:
    """Source-level configuration for Charter §8 slotless Silver builds."""

    source: str
    sql_dir: Path
    schema: str = 'iceberg.silver'
    build_state_table: str | None = None
    max_partitions_per_batch: int = DEFAULT_MAX_PARTITIONS_PER_BATCH
    min_completeness_ratio: float = DEFAULT_MIN_COMPLETENESS_RATIO
    stage_before_delete: bool = False

    def __post_init__(self) -> None:
        clean = self.source.strip().lower()
        if not _SOURCE_RE.fullmatch(clean):
            raise ValueError(f'invalid source: {self.source!r}')
        object.__setattr__(self, 'source', clean)
        object.__setattr__(self, 'sql_dir', Path(self.sql_dir))
        if not _CATALOG_SCHEMA_RE.fullmatch(self.schema):
            raise ValueError(f'schema must be <catalog>.<schema>, got {self.schema!r}')
        state_tbl = self.build_state_table or f'iceberg.ops.{clean}_silver_build_state'
        if not _QUALIFIED_RE.fullmatch(state_tbl):
            raise ValueError(f'build_state_table must be <cat>.<sch>.<tbl>, got {state_tbl!r}')
        object.__setattr__(self, 'build_state_table', state_tbl)
        batch = int(self.max_partitions_per_batch)
        if not 1 <= batch <= MAX_PARTITIONS_PER_BATCH_CAP:
            raise ValueError(
                f'max_partitions_per_batch must be 1–{MAX_PARTITIONS_PER_BATCH_CAP}, got {batch}'
            )
        object.__setattr__(self, 'max_partitions_per_batch', batch)
        ratio = float(self.min_completeness_ratio)
        if not math.isfinite(ratio) or not (0.0 < ratio <= 1.0):
            raise ValueError('min_completeness_ratio must be in (0, 1]')
        object.__setattr__(self, 'min_completeness_ratio', ratio)
        if not isinstance(self.stage_before_delete, bool):
            raise TypeError('stage_before_delete must be a bool')


def _run(cur, sql: str) -> list:
    cur.execute(sql)
    return cur.fetchall()


def _str(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _is_memory_error(exc: BaseException) -> bool:
    return bool(_MEMORY_ERROR.search(str(exc)))


def template_sha(sql_path: Path) -> str:
    return hashlib.sha256(Path(sql_path).read_bytes()).hexdigest()


def wrap_select(sql: str, where: str = 'TRUE') -> str:
    clean = sql.strip().rstrip(';').strip()
    return (
        'SELECT *, CAST(current_timestamp AS TIMESTAMP(6) WITH TIME ZONE) AS _silver_created_at\n'
        f'FROM (\n{clean}\n) src\nWHERE {where}'
    )


def _table_exists(cur, schema: str, table_name: str) -> bool:
    catalog, schema_name = schema.split('.')
    rows = _run(cur, (
        'SELECT table_name\n'
        f'FROM {catalog}.information_schema.tables\n'
        f'WHERE table_schema = {_str(schema_name)}\n'
        f'  AND table_name = {_str(table_name)}'
    ))
    return bool(rows)


def _is_int_type(col_type: str) -> bool:
    return col_type.strip().lower() in ('bigint', 'int', 'integer', 'smallint')


def _format_literal(value: Any, col_type: str = 'varchar') -> str:
    if _is_int_type(col_type):
        return str(int(value))
    return _str(value)


def _col_sort_key(value: str, col_type: str = 'varchar') -> tuple[int, Any]:
    if _is_int_type(col_type):
        return (0, int(value))
    return (1, value)


def _normalize_key_tuple(key: Any, n_cols: int) -> tuple[str, ...]:
    if isinstance(key, (str, bytes)):
        raise TypeError(f'partition key must be a tuple/sequence of {n_cols} item(s), not str')
    parts = tuple(key)
    if len(parts) != n_cols:
        raise ValueError(f'partition key {parts!r} does not match {n_cols} partition column(s)')
    if any(v is None for v in parts):
        raise ValueError(f'partition key must not contain None: {parts!r}')
    return tuple(str(v) for v in parts)


def _sort_partition_keys(
    cols: Sequence[str],
    keys: Iterable[tuple[str, ...]],
    column_types: Mapping[str, str] | None = None,
) -> list[tuple[str, ...]]:
    types = column_types or {}
    return sorted(
        keys,
        key=lambda k: tuple(_col_sort_key(v, types.get(c, 'varchar')) for c, v in zip(cols, k)),
    )


def encode_partition_key(key: tuple[Any, ...] | None) -> str:
    """Serialize a partition key tuple canonically for build-state storage."""
    if not key:
        return ''
    if isinstance(key, (str, bytes)):
        raise TypeError('partition key must be a tuple/sequence, not str')
    if any(v is None for v in key):
        raise ValueError(f'partition key must not contain None: {key!r}')
    return json.dumps([str(v) for v in key], separators=(',', ':'))


def decode_partition_key(raw: str, n_cols: int) -> tuple[str, ...]:
    if n_cols == 0:
        if raw != '':
            raise ValueError(f'expected empty partition key for unpartitioned table, got {raw!r}')
        return ()
    if not raw:
        raise ValueError('expected non-empty serialized partition key')
    parts = json.loads(raw)
    if not isinstance(parts, list) or len(parts) != n_cols or any(v is None for v in parts):
        raise ValueError(f'partition key mismatch: expected {n_cols} non-null items, got {parts!r}')
    return tuple(str(v) for v in parts)


def partitions_where(
    partition_columns: Sequence[str],
    keys: Iterable[tuple[Any, ...]],
    *,
    column_types: Mapping[str, str] | None = None,
) -> str:
    """Render sargable SQL predicate for 1-, 2-, or N-column partition key tuples."""
    if isinstance(partition_columns, (str, bytes)):
        raise TypeError('partition_columns must be a sequence of column names, not str')
    cols = tuple(partition_columns)
    if not cols:
        raise ValueError('partition_columns must not be empty')
    if isinstance(keys, (str, bytes)):
        raise TypeError('keys must be an iterable of partition key tuples, not str')
    types = column_types or {}
    deduped = {_normalize_key_tuple(k, len(cols)) for k in keys}
    if not deduped:
        raise ValueError('keys must not be empty')
    normalized = _sort_partition_keys(cols, deduped, types)

    if len(cols) == 1:
        col = cols[0]
        ctype = types.get(col, 'varchar')
        literals = ', '.join(_format_literal(k[0], ctype) for k in normalized)
        return f'{col} IN ({literals})'

    if len(cols) == 2:
        c1, c2 = cols
        t1, t2 = types.get(c1, 'varchar'), types.get(c2, 'varchar')
        grouped: dict[str, list[str]] = {}
        for v1, v2 in normalized:
            grouped.setdefault(v1, []).append(v2)
        clauses = []
        for v1 in sorted(grouped, key=lambda v: _col_sort_key(v, t1)):
            lits2 = ', '.join(
                _format_literal(v2, t2)
                for v2 in sorted(grouped[v1], key=lambda v: _col_sort_key(v, t2))
            )
            clauses.append(f'{c1} = {_format_literal(v1, t1)} AND {c2} IN ({lits2})')
        if len(clauses) == 1:
            return clauses[0]
        return '(' + ' OR '.join(f'({c})' for c in clauses) + ')'

    clauses = []
    for k in normalized:
        conj = ' AND '.join(
            f'{col} = {_format_literal(val, types.get(col, "varchar"))}'
            for col, val in zip(cols, k)
        )
        clauses.append(f'({conj})')
    return clauses[0] if len(clauses) == 1 else '(' + ' OR '.join(clauses) + ')'


def ensure_build_state_table(cur, cfg: SilverSourceConfig) -> None:
    _run(cur, (
        f'CREATE TABLE IF NOT EXISTS {cfg.build_state_table} (\n'
        '    table_name varchar,\n'
        '    partition_key varchar,\n'
        '    signal_hash varchar,\n'
        '    signal_rows bigint,\n'
        '    sql_sha varchar,\n'
        '    built_at timestamp(6),\n'
        '    run_id varchar\n'
        ") WITH (format = 'PARQUET')"
    ))


def _read_build_state_rows(
    cur, cfg: SilverSourceConfig, table_name: str, *, n_cols: int = 0,
) -> tuple[dict[tuple[str, ...], Signal], dict[tuple[str, ...], str]]:
    rows = _run(cur, (
        'SELECT partition_key, signal_hash, signal_rows, sql_sha\n'
        f'FROM {cfg.build_state_table}\n'
        f'WHERE table_name = {_str(table_name)}'
    ))
    state: dict[tuple[str, ...], Signal] = {}
    shas_by_key: dict[tuple[str, ...], str] = {}
    for raw_key, sig_hash, sig_rows, sha in rows:
        key = decode_partition_key(raw_key, n_cols)
        state[key] = (str(sig_hash), int(sig_rows))
        shas_by_key[key] = str(sha)
    return state, shas_by_key


def read_build_state(
    cur, cfg: SilverSourceConfig, table_name: str, *, n_cols: int = 0,
) -> tuple[dict[tuple[str, ...], Signal], set[str]]:
    state, shas_by_key = _read_build_state_rows(cur, cfg, table_name, n_cols=n_cols)
    return state, set(shas_by_key.values())


def _delete_table_state(
    cur, cfg: SilverSourceConfig, table_name: str, encoded_keys: Iterable[str] | None = None,
) -> None:
    where = f'table_name = {_str(table_name)}'
    if encoded_keys is not None:
        key_list = sorted(set(encoded_keys))
        if not key_list:
            return
        where += f"\n  AND partition_key IN ({', '.join(_str(k) for k in key_list)})"
    _run(cur, f'DELETE FROM {cfg.build_state_table}\nWHERE {where}')


def write_build_state_batch(
    cur,
    cfg: SilverSourceConfig,
    table_name: str,
    signals: Mapping[tuple[str, ...], Signal],
    sql_sha: str,
    run_id: str,
    *,
    existing_keys: set[tuple[str, ...]] | None = None,
) -> None:
    """Replace build-state rows for ``signals``; skip DELETE when no keys exist in state."""
    if not signals:
        return
    if existing_keys is None:
        _delete_table_state(cur, cfg, table_name, [encode_partition_key(k) for k in signals])
    else:
        to_delete = [encode_partition_key(k) for k in signals if k in existing_keys]
        if to_delete:
            _delete_table_state(cur, cfg, table_name, to_delete)

    values = ',\n'.join(
        '    ({table}, {pkey}, {shash}, {srows}, {sha}, CURRENT_TIMESTAMP, {run})'.format(
            table=_str(table_name),
            pkey=_str(encode_partition_key(k)),
            shash=_str(sig[0]),
            srows=int(sig[1]),
            sha=_str(sql_sha),
            run=_str(run_id),
        )
        for k, sig in sorted(signals.items())
    )
    _run(cur, (
        f'INSERT INTO {cfg.build_state_table} '
        '(table_name, partition_key, signal_hash, signal_rows, sql_sha, built_at, run_id)\n'
        f'VALUES\n{values}'
    ))


def assert_completeness(
    actual_count: int,
    expected_count: int,
    *,
    min_ratio: float = DEFAULT_MIN_COMPLETENESS_RATIO,
    label: str = 'silver',
) -> None:
    """Fail closed when ``actual_count`` falls below ``min_ratio * expected_count``."""
    if expected_count <= 0:
        return
    if actual_count < min_ratio * expected_count:
        raise RuntimeError(
            f'{label}: completeness guard refused update '
            f'({actual_count} < {min_ratio:.2f} * {expected_count})'
        )


def _bucket_predicate(spec: SilverTableSpec, bucket: int) -> str:
    """Return a total, NULL-safe and negative-safe Trino bucket predicate in 0..buckets-1."""
    if spec.bucket_type == 'varchar':
        hash_expr = f"from_big_endian_64(xxhash64(to_utf8(COALESCE({spec.bucket_column}, ''))))"
    else:
        hash_expr = f'COALESCE({spec.bucket_column}, 0)'
    return f'(({hash_expr} % {spec.buckets}) + {spec.buckets}) % {spec.buckets} = {bucket}'


def _is_positional_schema_drift(exc: BaseException) -> bool:
    """True for Trino #741 positional ``ICEBERG_COMMIT_ERROR`` on CREATE OR REPLACE."""
    msg = str(exc)
    return 'ICEBERG_COMMIT_ERROR' in msg and 'respective positions' in msg


def _create_or_replace_table(
    cur, relation: str, ctas_sql: str, *, log: Callable[[str], Any] = _LOG.info,
) -> None:
    """Execute ``CREATE OR REPLACE TABLE``, auto-healing #741 positional schema drift."""
    try:
        _run(cur, ctas_sql)
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        if not _is_positional_schema_drift(exc):
            raise
        log(f'{relation}: positional schema drift (#741), dropping and retrying CTAS')
        _run(cur, f'DROP TABLE IF EXISTS {relation}')
        _run(cur, ctas_sql)


def _drop_stage_best_effort(cur, stage_rel: str, *, ignore_all: bool) -> None:
    try:
        _run(cur, f'DROP TABLE IF EXISTS {stage_rel}')
    except SilverAdmissionClosed:
        return
    except Exception:
        if ignore_all:
            return
        raise


def build_unpartitioned_table(
    cur,
    cfg: SilverSourceConfig,
    spec: SilverTableSpec,
    *,
    render_sql: Callable[..., str],
    current_signal: Signal,
    run_id: str,
    force_rebuild: bool = False,
    log: Callable[[str], Any] = _LOG.info,
) -> int:
    """Build an unpartitioned Silver table atomically via CTAS when signal or SQL changed."""
    if spec.partition_columns:
        raise ValueError(f'{spec.table_name}: expected unpartitioned spec')
    ensure_build_state_table(cur, cfg)
    sql_sha = template_sha(cfg.sql_dir / spec.sql_file)
    state, shas = read_build_state(cur, cfg, spec.table_name, n_cols=0)
    relation = f'{cfg.schema}.{spec.table_name}'

    if (
        not force_rebuild
        and shas == {sql_sha}
        and state.get(()) == current_signal
        and _table_exists(cur, cfg.schema, spec.table_name)
    ):
        return 0

    if spec.buckets <= 1:
        select = wrap_select(render_sql(spec, entity_scope='TRUE'))
        _create_or_replace_table(
            cur, relation, f"CREATE OR REPLACE TABLE {relation}\nWITH (format = 'PARQUET')\nAS\n{select}",
            log=log,
        )
    else:
        stage_rel = f'{relation}_stage'
        # Pre-build cleanup must fail closed if admission is closed or Trino errors.
        _run(cur, f'DROP TABLE IF EXISTS {stage_rel}')
        empty_select = wrap_select(render_sql(spec, entity_scope='FALSE'), 'FALSE')
        succeeded = False
        try:
            _run(cur, f"CREATE TABLE {stage_rel}\nWITH (format = 'PARQUET')\nAS\n{empty_select}\nWITH NO DATA")
            for bucket in range(spec.buckets):
                entity_scope = _bucket_predicate(spec, bucket)
                bucket_select = wrap_select(render_sql(spec, entity_scope=entity_scope))
                _run(cur, f'INSERT INTO {stage_rel}\n{bucket_select}')
                log(f'{spec.table_name}: bucket {bucket + 1}/{spec.buckets} staged')
            _create_or_replace_table(
                cur, relation,
                f"CREATE OR REPLACE TABLE {relation}\nWITH (format = 'PARQUET')\nAS\nSELECT * FROM {stage_rel}",
                log=log,
            )
            succeeded = True
        finally:
            _drop_stage_best_effort(cur, stage_rel, ignore_all=not succeeded)

    write_build_state_batch(
        cur, cfg, spec.table_name, {(): current_signal}, sql_sha, run_id,
        existing_keys=set(state),
    )
    return 1


def _bronze_where(spec: SilverTableSpec, wave_keys: Sequence[tuple[str, ...]]) -> str:
    b_cols = spec.bronze_partition_columns or spec.partition_columns
    b_types = {
        b_col: spec.partition_types.get(s_col, 'varchar')
        for s_col, b_col in zip(spec.partition_columns, b_cols)
    }
    return partitions_where(b_cols, wave_keys, column_types=b_types)


def _group_partition_counts(
    cur, relation: str, partition_columns: Sequence[str], where: str | None = None,
) -> tuple[dict[tuple[str, ...], int], bool]:
    """Return ``({partition_key: count}, has_null_partition_key)`` from ``relation``."""
    cols_sql = ', '.join(partition_columns)
    where_sql = f'\nWHERE {where}' if where else ''
    rows = _run(cur, f'SELECT {cols_sql}, COUNT(*)\nFROM {relation}{where_sql}\nGROUP BY {cols_sql}')
    n_cols = len(partition_columns)
    counts: dict[tuple[str, ...], int] = {}
    has_null = False
    for row in rows:
        raw_key = row[:n_cols]
        cnt = int(row[n_cols] or 0)
        if any(v is None for v in raw_key):
            if cnt > 0:
                has_null = True
            continue
        k = _normalize_key_tuple(raw_key, n_cols)
        counts[k] = counts.get(k, 0) + cnt
    return counts, has_null


def _build_partition_wave(
    cur,
    cfg: SilverSourceConfig,
    spec: SilverTableSpec,
    *,
    render_sql: Callable[..., str],
    wave_keys: list[tuple[str, ...]],
    target_signals: Mapping[tuple[str, ...], Signal],
    state: dict[tuple[str, ...], Signal],
    sql_sha: str,
    run_id: str,
    allow_shrink: bool = False,
    log: Callable[[str], Any] = _LOG.info,
) -> int:
    relation = f'{cfg.schema}.{spec.table_name}'
    where = partitions_where(spec.partition_columns, wave_keys, column_types=spec.partition_types)
    bronze_where = _bronze_where(spec, wave_keys)
    select = wrap_select(
        render_sql(spec, partition_scope=bronze_where, partition_keys=tuple(wave_keys)),
        where,
    )
    if not cfg.stage_before_delete:
        try:
            _run(cur, f'DELETE FROM {relation}\nWHERE {where}')
            _run(cur, f'INSERT INTO {relation}\n{select}')
        except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
            if len(wave_keys) == 1 or not _is_memory_error(exc):
                raise
            half = len(wave_keys) // 2
            log(f'{spec.table_name}: memory limit on {len(wave_keys)} partitions, splitting in half')
            return (
                _build_partition_wave(
                    cur, cfg, spec, render_sql=render_sql, wave_keys=wave_keys[:half],
                    target_signals=target_signals, state=state, sql_sha=sql_sha, run_id=run_id,
                    allow_shrink=allow_shrink, log=log,
                )
                + _build_partition_wave(
                    cur, cfg, spec, render_sql=render_sql, wave_keys=wave_keys[half:],
                    target_signals=target_signals, state=state, sql_sha=sql_sha, run_id=run_id,
                    allow_shrink=allow_shrink, log=log,
                )
            )

        batch_signals = {k: target_signals[k] for k in wave_keys}
        write_build_state_batch(
            cur, cfg, spec.table_name, batch_signals, sql_sha, run_id,
            existing_keys=set(state),
        )
        state.update(batch_signals)
        return len(wave_keys)

    stage_rel = f'{relation}_stage'
    # Pre-build cleanup must fail closed if admission is closed or Trino errors.
    _run(cur, f'DROP TABLE IF EXISTS {stage_rel}')
    try:
        _run(cur, f"CREATE TABLE {stage_rel}\nWITH (format = 'PARQUET')\nAS\n{select}")
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        _drop_stage_best_effort(cur, stage_rel, ignore_all=True)
        if len(wave_keys) == 1 or not _is_memory_error(exc):
            raise
        half = len(wave_keys) // 2
        log(f'{spec.table_name}: memory limit staging {len(wave_keys)} partitions, splitting in half')
        return (
            _build_partition_wave(
                cur, cfg, spec, render_sql=render_sql, wave_keys=wave_keys[:half],
                target_signals=target_signals, state=state, sql_sha=sql_sha, run_id=run_id,
                allow_shrink=allow_shrink, log=log,
            )
            + _build_partition_wave(
                cur, cfg, spec, render_sql=render_sql, wave_keys=wave_keys[half:],
                target_signals=target_signals, state=state, sql_sha=sql_sha, run_id=run_id,
                allow_shrink=allow_shrink, log=log,
            )
        )

    succeeded = False
    try:
        stage_counts, has_null_stage = _group_partition_counts(cur, stage_rel, spec.partition_columns)
        if has_null_stage:
            raise RuntimeError(f'{spec.table_name}: stage leaked NULL partition key')
        unexpected_keys = sorted(set(stage_counts) - set(wave_keys))
        if unexpected_keys:
            raise RuntimeError(f'{spec.table_name}: stage leaked out-of-scope partition(s): {unexpected_keys}')

        live_counts, _ = _group_partition_counts(cur, relation, spec.partition_columns, where=where)
        for k in wave_keys:
            staged_cnt = stage_counts.get(k, 0)
            live_cnt = live_counts.get(k, 0)
            if not allow_shrink:
                if live_cnt > 0:
                    assert_completeness(
                        staged_cnt, live_cnt,
                        min_ratio=cfg.min_completeness_ratio,
                        label=f'{spec.table_name}[{k}]',
                    )
                elif k in state and target_signals[k][1] > 0 and staged_cnt == 0:
                    raise RuntimeError(
                        f'{spec.table_name}[{k}]: completeness guard refused empty stage '
                        'for previously populated partition'
                    )

        def _apply_from_stage(apply_keys: list[tuple[str, ...]]) -> int:
            apply_where = partitions_where(
                spec.partition_columns, apply_keys, column_types=spec.partition_types,
            )
            try:
                _run(cur, f'DELETE FROM {relation}\nWHERE {apply_where}')
                _run(cur, f'INSERT INTO {relation}\nSELECT * FROM {stage_rel}\nWHERE {apply_where}')
            except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
                if len(apply_keys) == 1 or not _is_memory_error(exc):
                    raise
                half = len(apply_keys) // 2
                log(f'{spec.table_name}: memory limit applying {len(apply_keys)} staged partitions, splitting in half')
                return _apply_from_stage(apply_keys[:half]) + _apply_from_stage(apply_keys[half:])

            batch_signals = {k: target_signals[k] for k in apply_keys}
            write_build_state_batch(
                cur, cfg, spec.table_name, batch_signals, sql_sha, run_id,
                existing_keys=set(state),
            )
            state.update(batch_signals)
            return len(apply_keys)

        rebuilt = _apply_from_stage(wave_keys)
        succeeded = True
        return rebuilt
    finally:
        _drop_stage_best_effort(cur, stage_rel, ignore_all=not succeeded)


def _output_matches_table(cur, cfg: SilverSourceConfig, spec: SilverTableSpec, empty_select: str) -> bool:
    """Return True if live physical table columns match a ``WITH NO DATA`` probe."""
    catalog, schema_name = cfg.schema.split('.')
    probe_name = f'{spec.table_name}_schema_probe'
    probe_rel = f'{cfg.schema}.{probe_name}'
    _run(cur, f'DROP TABLE IF EXISTS {probe_rel}')
    succeeded = False
    try:
        _run(cur, (
            f'CREATE TABLE {probe_rel}\n'
            "WITH (format = 'PARQUET')\n"
            f'AS\n{empty_select}\nWITH NO DATA'
        ))
        col_sql = (
            'SELECT column_name, data_type\n'
            f'FROM {catalog}.information_schema.columns\n'
            f'WHERE table_schema = {_str(schema_name)}\n'
            '  AND table_name = {tbl}\n'
            'ORDER BY ordinal_position'
        )
        expected_rows = _run(cur, col_sql.format(tbl=_str(probe_name)))
        actual_rows = _run(cur, col_sql.format(tbl=_str(spec.table_name)))
        succeeded = True
    finally:
        _drop_stage_best_effort(cur, probe_rel, ignore_all=not succeeded)
    if (
        not expected_rows
        or not actual_rows
        or len(expected_rows[0]) < 2
        or len(actual_rows[0]) < 2
    ):
        return True
    expected = [(str(r[0]), re.sub(r'\bvarchar\(\d+\)', 'varchar', str(r[1]))) for r in expected_rows]
    actual = [(str(r[0]), re.sub(r'\bvarchar\(\d+\)', 'varchar', str(r[1]))) for r in actual_rows]
    return actual == expected


def build_partitioned_table(
    cur,
    cfg: SilverSourceConfig,
    spec: SilverTableSpec,
    *,
    render_sql: Callable[..., str],
    target_signals: Mapping[tuple[Any, ...], Signal],
    run_id: str,
    scope_keys: Iterable[tuple[Any, ...]] | None = None,
    force_rebuild: bool = False,
    allow_shrink: bool = False,
    allow_full_wipe: bool = False,
    log: Callable[[str], Any] = _LOG.info,
) -> int:
    """Incrementally rebuild changed partitions in waves with OOM split-in-half fallback."""
    n_cols = len(spec.partition_columns)
    if n_cols == 0:
        raise ValueError(f'{spec.table_name}: expected partitioned spec')
    if isinstance(target_signals, (str, bytes)):
        raise TypeError('target_signals must be a mapping')
    normalized_targets = {
        _normalize_key_tuple(k, n_cols): (str(sig[0]), int(sig[1]))
        for k, sig in target_signals.items()
    }
    # Validate integer partition keys upfront before any DDL or state mutation.
    _sort_partition_keys(spec.partition_columns, normalized_targets, spec.partition_types)

    scope_set: set[tuple[str, ...]] | None = None
    if scope_keys is not None:
        if isinstance(scope_keys, (str, bytes)):
            raise TypeError('scope_keys must be an iterable of partition key tuples, not str')
        normalized_scope = _sort_partition_keys(
            spec.partition_columns,
            {_normalize_key_tuple(k, n_cols) for k in scope_keys},
            spec.partition_types,
        )
        if not normalized_scope:
            raise ValueError('scope_keys must not be empty when provided')
        scope_set = set(normalized_scope)

    ensure_build_state_table(cur, cfg)
    sql_sha = template_sha(cfg.sql_dir / spec.sql_file)
    relation = f'{cfg.schema}.{spec.table_name}'
    state, shas_by_key = _read_build_state_rows(cur, cfg, spec.table_name, n_cols=n_cols)
    shas = set(shas_by_key.values())

    if scope_set is None:
        if state and not (allow_full_wipe or allow_shrink):
            assert_completeness(
                len(normalized_targets), len(state),
                min_ratio=cfg.min_completeness_ratio, label=spec.table_name,
            )
    else:
        scoped_state = {k for k in state if k in scope_set}
        scoped_targets = {k for k in normalized_targets if k in scope_set}
        if scoped_state and not (allow_full_wipe or allow_shrink):
            assert_completeness(
                len(scoped_targets), len(scoped_state),
                min_ratio=cfg.min_completeness_ratio, label=spec.table_name,
            )

    part_arr = ', '.join(_str(c) for c in spec.partition_columns)
    empty_select = wrap_select(
        render_sql(spec, partition_scope='FALSE', partition_keys=()), 'FALSE',
    )
    if not _table_exists(cur, cfg.schema, spec.table_name):
        if state:
            _delete_table_state(cur, cfg, spec.table_name)
        state = {}
        shas_by_key = {}
        _run(cur, (
            f'CREATE TABLE IF NOT EXISTS {relation}\n'
            f"WITH (format = 'PARQUET', partitioning = ARRAY[{part_arr}])\n"
            f'AS\n{empty_select}\nWITH NO DATA'
        ))
    elif scope_set is not None:
        if not _output_matches_table(cur, cfg, spec, empty_select):
            raise RuntimeError(
                f'{spec.table_name}: schema drift detected during scoped build; '
                'run an unscoped build to replace table'
            )
    elif not state or (shas - {sql_sha}) or not _output_matches_table(cur, cfg, spec, empty_select):
        log(f'{spec.table_name}: template/schema changed, replacing table and rebuilding in full')
        if state:
            _delete_table_state(cur, cfg, spec.table_name)
        state = {}
        shas_by_key = {}
        _create_or_replace_table(
            cur, relation,
            (
                f'CREATE OR REPLACE TABLE {relation}\n'
                f"WITH (format = 'PARQUET', partitioning = ARRAY[{part_arr}])\n"
                f'AS\n{empty_select}\nWITH NO DATA'
            ),
            log=log,
        )

    gone_iter = (
        (k for k in state if k not in normalized_targets)
        if scope_set is None
        else (k for k in state if k in scope_set and k not in normalized_targets)
    )
    gone = _sort_partition_keys(spec.partition_columns, gone_iter, spec.partition_types)
    rebuilt = 0
    for start in range(0, len(gone), cfg.max_partitions_per_batch):
        wave_gone = gone[start:start + cfg.max_partitions_per_batch]
        log(f'{spec.table_name}: dropping {len(wave_gone)} vanished partition(s)')
        where = partitions_where(spec.partition_columns, wave_gone, column_types=spec.partition_types)
        _run(cur, f'DELETE FROM {relation}\nWHERE {where}')
        _delete_table_state(
            cur, cfg, spec.table_name, [encode_partition_key(k) for k in wave_gone],
        )
        for k in wave_gone:
            state.pop(k, None)
            shas_by_key.pop(k, None)
        rebuilt += len(wave_gone)

    changed_iter = (
        k for k, sig in normalized_targets.items()
        if (scope_set is None or k in scope_set)
        and (force_rebuild or state.get(k) != sig or shas_by_key.get(k) != sql_sha)
    )
    changed = _sort_partition_keys(spec.partition_columns, changed_iter, spec.partition_types)
    for start in range(0, len(changed), cfg.max_partitions_per_batch):
        rebuilt += _build_partition_wave(
            cur, cfg, spec, render_sql=render_sql,
            wave_keys=changed[start:start + cfg.max_partitions_per_batch],
            target_signals=normalized_targets, state=state, sql_sha=sql_sha, run_id=run_id,
            allow_shrink=allow_shrink, log=log,
        )
    return rebuilt


def build_reconciliation_sql(
    cfg: SilverSourceConfig,
    specs: Sequence[SilverTableSpec],
    *,
    bronze_count_sqls: Mapping[str, str] | None = None,
) -> str:
    """Build a single UNION ALL reconciliation SQL verifying row parity and PK hygiene."""
    if not specs:
        raise ValueError('specs must not be empty')
    bronze_map = dict(bronze_count_sqls or {})
    spec_names = {s.table_name for s in specs}
    unknown = sorted(set(bronze_map) - spec_names)
    if unknown:
        raise ValueError(f'bronze_count_sqls references unknown table(s): {unknown}')

    branches = []
    for spec in specs:
        relation = f'{cfg.schema}.{spec.table_name}'
        if spec.natural_key:
            pk_cols = ', '.join(spec.natural_key)
            distinct_expr = (
                f'COUNT(DISTINCT ROW({pk_cols}))'
                if len(spec.natural_key) > 1 else f'COUNT(DISTINCT {pk_cols})'
            )
            null_pk_cond = ' OR '.join(f'{c} IS NULL' for c in spec.natural_key)
            null_pk_expr = f'COUNT_IF({null_pk_cond})'
        else:
            distinct_expr = 'COUNT(*)'
            null_pk_expr = 'CAST(0 AS BIGINT)'

        if spec.table_name in bronze_map:
            bronze_sub = str(bronze_map[spec.table_name]).strip().rstrip(';').strip()
            if not bronze_sub:
                raise ValueError(f'bronze_count_sqls[{spec.table_name!r}] must not be empty')
            bronze_expr = f'CAST(({bronze_sub}) AS BIGINT)'
        else:
            bronze_expr = 'CAST(NULL AS BIGINT)'
        branches.append(
            'SELECT\n'
            f'    {_str(spec.table_name)} AS table_name,\n'
            '    COUNT(*) AS silver_rows,\n'
            f'    {distinct_expr} AS distinct_pk_rows,\n'
            f'    {null_pk_expr} AS null_pk_rows,\n'
            '    COUNT_IF(_silver_created_at IS NULL) AS null_created_at_rows,\n'
            f'    {bronze_expr} AS bronze_rows\n'
            f'FROM {relation}'
        )
    return '\nUNION ALL\n'.join(branches)
