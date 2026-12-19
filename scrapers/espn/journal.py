"""ESPN request journal in ``iceberg.ops`` (#1500, #2730).

One row per ``RequestLedgerEntry``: address, status, attempts, bytes,
encoding, latency, pace step and lane, so a blocked origin or a slow step is
visible in Iceberg/Trino.  In zero-Trino PyIceberg mode (#2730), DDL and
appends execute directly via ``PyIcebergBronzeWriter``.
"""

from __future__ import annotations

import json
import math
import re
from datetime import datetime, timezone
from typing import Any, Iterable, Sequence

import pyarrow as pa

from scrapers.base.pyiceberg_writer import WriteSpec

from .transport_contracts import RequestLedgerEntry
from .trino_manager import ensure_pyiceberg_table, extract_pyiceberg_writer

_OPS_TABLE_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")

OPS_DATABASE = "ops"
JOURNAL_SCHEMA = "iceberg.ops"
JOURNAL_TABLE_NAME = "espn_request_journal_v1"
JOURNAL_TABLE = f"{JOURNAL_SCHEMA}.{JOURNAL_TABLE_NAME}"
JOURNAL_COLUMNS = (
    ("request_date", "date"),
    ("requested_at", "timestamp(6)"),
    ("run_id", "varchar"),
    ("task_id", "varchar"),
    ("url_fingerprint", "varchar"),
    ("endpoint", "varchar"),
    ("host", "varchar"),
    ("transport_origin", "varchar"),
    ("lane", "varchar"),
    ("step", "integer"),
    ("attempts", "integer"),
    ("status", "integer"),
    ("origin_attempts", "varchar"),
    ("direct_bytes", "bigint"),
    ("content_encoding", "varchar"),
    ("latency_ms", "double"),
    ("disposition", "varchar"),
    ("error", "varchar"),
    ("raw_uri", "varchar"),
    ("content_hash", "varchar"),
)
_BATCH_ROWS = 500

_SQL_TO_ARROW_TYPE = {
    "varchar": pa.string(),
    "integer": pa.int32(),
    "bigint": pa.int64(),
    "double": pa.float64(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "timestamp(6)": pa.timestamp("us"),
}


def sql_columns_to_arrow_schema(columns: Sequence[tuple[str, str]]) -> pa.Schema:
    """Convert ``(name, trino_sql_type)`` declarations to a nullable PyArrow schema."""
    fields = []
    for name, sql_type in columns:
        key = sql_type.strip().lower()
        if key not in _SQL_TO_ARROW_TYPE:
            raise ValueError(f"Unsupported ops column SQL type for {name!r}: {sql_type!r}")
        fields.append(pa.field(name, _SQL_TO_ARROW_TYPE[key], nullable=True))
    return pa.schema(fields)


JOURNAL_ARROW_SCHEMA = sql_columns_to_arrow_schema(JOURNAL_COLUMNS)


def _execute(conn, sql: str) -> None:
    # fetchall() lets the statement finish; a bare close() cancels it in Trino.
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        cursor.fetchall()
    finally:
        cursor.close()


def ops_table_exists(conn, table_name: str) -> bool:
    """Metadata check (PyIceberg catalog load in zero-Trino mode, else information_schema)."""
    if not _OPS_TABLE_NAME_RE.fullmatch(table_name):
        raise ValueError(f"invalid ops table name: {table_name!r}")
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        from pyiceberg.exceptions import NoSuchTableError

        try:
            pywriter.load_table(OPS_DATABASE, table_name)
            return True
        except NoSuchTableError:
            return False

    cursor = None
    try:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT table_name FROM iceberg.information_schema.tables "
            f"WHERE table_schema = 'ops' AND table_name = '{table_name}'"
        )
        rows = cursor.fetchall()
        return any(row and row[0] == table_name for row in rows)
    except Exception:
        return False
    finally:
        if cursor is not None:
            cursor.close()


def ensure_journal_table(conn) -> None:
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        ensure_pyiceberg_table(
            pywriter,
            OPS_DATABASE,
            JOURNAL_TABLE_NAME,
            JOURNAL_ARROW_SCHEMA,
            partition_columns=("request_date",),
        )
        return
    if ops_table_exists(conn, JOURNAL_TABLE_NAME):
        return
    _execute(conn, f"CREATE SCHEMA IF NOT EXISTS {JOURNAL_SCHEMA}")
    columns = ", ".join(f"{name} {sql_type}" for name, sql_type in JOURNAL_COLUMNS)
    _execute(
        conn,
        f"CREATE TABLE IF NOT EXISTS {JOURNAL_TABLE} ({columns}) "
        "WITH (partitioning = ARRAY['request_date'])",
    )


def journal_rows(
    entries: Iterable[RequestLedgerEntry], *, run_id: str, task_id: str
) -> list[dict[str, Any]]:
    rows = []
    for entry in entries:
        requested_at = (
            datetime.fromisoformat(entry.requested_at) if entry.requested_at else None
        )
        if requested_at is not None and requested_at.tzinfo is not None:
            requested_at = requested_at.astimezone(timezone.utc)
        rows.append(
            {
                "request_date": requested_at.date() if requested_at else None,
                "requested_at": requested_at,
                "run_id": run_id,
                "task_id": task_id,
                "url_fingerprint": entry.url_fingerprint,
                "endpoint": entry.endpoint.value,
                "host": entry.host,
                "transport_origin": entry.transport_origin,
                "lane": entry.lane,
                "step": entry.step,
                "attempts": entry.attempts,
                "status": entry.status,
                "origin_attempts": json.dumps(
                    [list(pair) for pair in entry.origin_attempts]
                ),
                "direct_bytes": entry.direct_bytes,
                "content_encoding": entry.content_encoding,
                "latency_ms": entry.latency_ms,
                "disposition": entry.disposition,
                "error": entry.error,
                "raw_uri": entry.raw_uri,
                "content_hash": entry.content_hash,
            }
        )
    return rows


def _literal(value: Any, sql_type: str) -> str:
    if value is None:
        return "NULL"
    if sql_type == "boolean":
        if not isinstance(value, bool):
            raise TypeError("boolean SQL literal requires bool")
        return "true" if value else "false"
    if sql_type == "date":
        return f"DATE '{value.isoformat()}'"
    if sql_type.startswith("timestamp"):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return f"TIMESTAMP '{value.isoformat(sep=' ', timespec='microseconds')}'"
    if sql_type in ("integer", "bigint"):
        if isinstance(value, bool):
            raise TypeError(f"{sql_type} SQL literal rejects bool")
        return str(int(value))
    if sql_type == "double":
        if isinstance(value, bool):
            raise TypeError("double SQL literal rejects bool")
        num = float(value)
        if not math.isfinite(num):
            raise ValueError("double SQL literal must be finite")
        return repr(num)
    return "'" + str(value).replace("'", "''") + "'"


def flush_journal(conn, rows: Sequence[dict[str, Any]]) -> int:
    """Insert rows into ``espn_request_journal_v1``; returns the number of rows written."""
    if not rows:
        return 0
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        from pyiceberg.exceptions import NoSuchTableError

        spec = WriteSpec(
            database=OPS_DATABASE,
            table=JOURNAL_TABLE_NAME,
            mode="append",
            natural_key=(),
            scope_filter={},
            source="espn",
        )
        try:
            pywriter.commit_batch(rows, spec)
        except NoSuchTableError:
            ensure_journal_table(pywriter)
            pywriter.commit_batch(rows, spec)
        return len(rows)

    names = ", ".join(name for name, _ in JOURNAL_COLUMNS)
    for start in range(0, len(rows), _BATCH_ROWS):
        values = ", ".join(
            "("
            + ", ".join(
                _literal(row.get(name), sql_type) for name, sql_type in JOURNAL_COLUMNS
            )
            + ")"
            for row in rows[start : start + _BATCH_ROWS]
        )
        _execute(conn, f"INSERT INTO {JOURNAL_TABLE} ({names}) VALUES {values}")
    return len(rows)


__all__ = [
    "JOURNAL_ARROW_SCHEMA",
    "JOURNAL_COLUMNS",
    "JOURNAL_TABLE",
    "JOURNAL_TABLE_NAME",
    "OPS_DATABASE",
    "ensure_journal_table",
    "flush_journal",
    "journal_rows",
    "ops_table_exists",
    "sql_columns_to_arrow_schema",
]
