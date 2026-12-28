"""Secure Trino DBAPI client for the isolated identity-airflow contour (P4b Stage 3, #2888).

Defaults to HTTPS port 8443 with HTTP Basic authentication and fails closed when
``TRINO_PASSWORD`` is missing in HTTPS mode (never silently downgrades to HTTP 8080).
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Mapping, Sequence

DEFAULT_TRINO_HOST = "trino"
DEFAULT_TRINO_PORT = 8443
DEFAULT_TRINO_HTTP_PORT = 8080
DEFAULT_TRINO_USER = "airflow"
DEFAULT_TRINO_CATALOG = "iceberg"
DEFAULT_TRINO_HTTP_SCHEME = "https"

SILVER_SOURCES: tuple[str, ...] = (
    "clubelo",
    "espn",
    "fbref",
    "fotmob",
    "sofascore",
    "transfermarkt",
    "whoscored",
)

_SQL_COMMENT_RE = re.compile(r"/\*.*?\*/|--[^\n]*", re.DOTALL)
_SQL_STRING_LITERAL_RE = re.compile(r"'(?:''|[^'])*'")
_WRITE_DDL_DML_RE = re.compile(
    r"^\s*(?:create|insert|delete|merge|drop|alter|update|truncate)\b"
    r"|^\s*with\b.*\b(?:insert|delete|merge|update)\b",
    re.IGNORECASE | re.DOTALL,
)
_SILVER_WRITE_TARGET_RE = re.compile(
    r"\b(?:create(?:\s+or\s+replace)?\s+(?:table|view)(?:\s+if\s+not\s+exists)?"
    r"|insert\s+into"
    r"|delete\s+from"
    r"|merge\s+into"
    r"|drop\s+(?:table|view)(?:\s+if\s+exists)?"
    r"|alter\s+(?:table|view)"
    r"|update"
    r"|truncate(?:\s+table)?)"
    r"\s+(?:iceberg\.)?silver\.([a-z][a-z0-9_]*)",
    re.IGNORECASE,
)
_PROBE_MARKER = "/* identity_silver_rebuild_probe */"


@dataclass(frozen=True)
class TrinoConnectionConfig:
    host: str
    port: int
    user: str
    password: str | None
    catalog: str
    schema: str | None = None
    http_scheme: str = DEFAULT_TRINO_HTTP_SCHEME
    verify: bool | str = False
    session_properties: Mapping[str, str] = field(
        default_factory=lambda: {"enable_dynamic_filtering": "false"}
    )


def parse_verify_ssl(raw: str | bool | None) -> bool | str:
    """Parse ``TRINO_VERIFY_SSL`` into a bool or CA bundle path.

    Empty/None defaults to ``False`` to match the cluster self-signed TLS
    convention in ``scrapers/base/trino_manager.py`` and ``dags/utils/silver_tasks.py``.
    """
    if raw is None:
        return False
    if isinstance(raw, bool):
        return raw
    s = str(raw).strip()
    if not s:
        return False
    low = s.lower()
    if low in ("false", "0", "no"):
        return False
    if low in ("true", "1", "yes"):
        return True
    return s


def load_trino_config_from_env(
    *,
    host: str | None = None,
    port: int | None = None,
    user: str | None = None,
    password: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    http_scheme: str | None = None,
    verify: bool | str | None = None,
    session_properties: Mapping[str, str] | None = None,
) -> TrinoConnectionConfig:
    """Build a fail-closed ``TrinoConnectionConfig`` from explicit args or env vars."""
    resolved_scheme = (
        (http_scheme if http_scheme is not None else os.environ.get("TRINO_HTTP_SCHEME", ""))
        .strip()
        .lower()
        or DEFAULT_TRINO_HTTP_SCHEME
    )
    if resolved_scheme not in ("https", "http"):
        raise ValueError(
            f"Unsupported TRINO_HTTP_SCHEME={resolved_scheme!r}; expected 'https' or 'http'"
        )

    raw_password = password if password is not None else os.environ.get("TRINO_PASSWORD")
    resolved_password = raw_password if (raw_password is not None and raw_password.strip()) else None

    if resolved_scheme == "https" and resolved_password is None:
        raise ValueError(
            "TRINO_PASSWORD must be set for HTTPS Trino connection (port 8443)"
        )

    resolved_host = (
        (host if host is not None else os.environ.get("TRINO_HOST", ""))
        .strip()
        or DEFAULT_TRINO_HOST
    )
    resolved_user = (
        (user if user is not None else os.environ.get("TRINO_USER", ""))
        .strip()
        or DEFAULT_TRINO_USER
    )
    resolved_catalog = (
        (catalog if catalog is not None else os.environ.get("TRINO_CATALOG", ""))
        .strip()
        or DEFAULT_TRINO_CATALOG
    )

    if port is not None:
        resolved_port = int(port)
    else:
        env_port = os.environ.get("TRINO_PORT", "").strip()
        if env_port:
            resolved_port = int(env_port)
        else:
            resolved_port = (
                DEFAULT_TRINO_PORT
                if resolved_scheme == "https"
                else DEFAULT_TRINO_HTTP_PORT
            )

    resolved_verify = (
        parse_verify_ssl(verify)
        if verify is not None
        else parse_verify_ssl(os.environ.get("TRINO_VERIFY_SSL"))
    )

    eff_session: dict[str, str] = {"enable_dynamic_filtering": "false"}
    if session_properties:
        eff_session.update({str(k): str(v) for k, v in session_properties.items()})

    return TrinoConnectionConfig(
        host=resolved_host,
        port=resolved_port,
        user=resolved_user,
        password=resolved_password,
        catalog=resolved_catalog,
        schema=schema,
        http_scheme=resolved_scheme,
        verify=resolved_verify,
        session_properties=eff_session,
    )


def open_identity_trino_connection(
    *,
    host: str | None = None,
    port: int | None = None,
    user: str | None = None,
    password: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    http_scheme: str | None = None,
    verify: bool | str | None = None,
    session_properties: Mapping[str, str] | None = None,
) -> Any:
    """Open a Trino DBAPI connection using fail-closed HTTPS 8443 defaults."""
    cfg = load_trino_config_from_env(
        host=host,
        port=port,
        user=user,
        password=password,
        catalog=catalog,
        schema=schema,
        http_scheme=http_scheme,
        verify=verify,
        session_properties=session_properties,
    )
    import trino

    kwargs: dict[str, Any] = {
        "host": cfg.host,
        "port": cfg.port,
        "user": cfg.user,
        "catalog": cfg.catalog,
        "http_scheme": cfg.http_scheme,
        "session_properties": dict(cfg.session_properties),
    }
    if cfg.schema is not None:
        kwargs["schema"] = cfg.schema
    if cfg.password is not None:
        kwargs["auth"] = trino.auth.BasicAuthentication(cfg.user, cfg.password)
    if cfg.http_scheme == "https":
        kwargs["verify"] = cfg.verify

    return trino.dbapi.connect(**kwargs)


def _normalize_cell(val: Any) -> Any:
    """Normalize DBAPI scalar values to match flat extractor expectations."""
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, bool):
        return bool(val)
    return val


def _sql_in_str(values: Sequence[str]) -> str:
    escaped = [str(v).replace("'", "''") for v in sorted(set(values))]
    return "(" + ",".join(f"'{v}'" for v in escaped) + ")"


def _sql_in_int(values: Sequence[str]) -> str:
    ints = sorted({int(str(v).strip()) for v in values if str(v).strip().isdigit()})
    return "(" + ",".join(str(v) for v in ints) + ")"


class TrinoQueryClient:
    """Context-managed read-only query wrapper around a Trino DBAPI connection."""

    def __init__(self, conn: Any, *, close_on_exit: bool = True) -> None:
        self.conn = conn
        self._close_on_exit = close_on_exit

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "TrinoQueryClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._close_on_exit:
            self.close()

    def iter_dicts(
        self,
        sql: str,
        cols: Sequence[str],
        *,
        batch_size: int = 25_000,
    ):
        """Stream rows from ``sql`` in bounded batches as dicts mapped by ``cols``."""
        cur = self.conn.cursor()
        ncols = len(cols)
        try:
            cur.execute(sql)
            while True:
                batch = cur.fetchmany(batch_size)
                if not batch:
                    break
                out: list[dict[str, Any]] = []
                for row in batch:
                    if len(row) != ncols:
                        raise ValueError(
                            f"Expected {ncols} columns for {list(cols)!r}, got {len(row)}"
                        )
                    out.append({c: _normalize_cell(v) for c, v in zip(cols, row)})
                yield out
        finally:
            cur.close()

    def query_dicts(
        self,
        sql: str,
        cols: Sequence[str],
        *,
        batch_size: int = 50_000,
    ) -> list[dict[str, Any]]:
        """Execute ``sql`` and collect rows as dicts mapped by ``cols``."""
        out: list[dict[str, Any]] = []
        for batch in self.iter_dicts(sql, cols, batch_size=batch_size):
            out.extend(batch)
        return out

    def query_batched(
        self,
        sql_template: str,
        ids: Sequence[str],
        cols: Sequence[str],
        *,
        is_int: bool = False,
        batch_size: int = 800,
    ) -> list[dict[str, Any]]:
        """Execute flat ``IN {in_list}`` queries in deterministic sorted chunks."""
        unique_ids = sorted({str(v) for v in ids if v is not None and str(v).strip()})
        out: list[dict[str, Any]] = []
        for i in range(0, len(unique_ids), batch_size):
            chunk = unique_ids[i : i + batch_size]
            in_list = _sql_in_int(chunk) if is_int else _sql_in_str(chunk)
            if in_list == "()":
                continue
            sql = sql_template.format(in_list=in_list)
            out.extend(self.query_dicts(sql, cols))
        return out

    def query_column(
        self,
        sql: str,
        *,
        batch_size: int = 50_000,
    ) -> list[str]:
        """Stream non-null values of the first column as strings."""
        cur = self.conn.cursor()
        out: list[str] = []
        try:
            cur.execute(sql)
            while True:
                batch = cur.fetchmany(batch_size)
                if not batch:
                    break
                for row in batch:
                    if row and row[0] is not None:
                        out.append(str(row[0]))
            return out
        finally:
            cur.close()

    def query_scalar(self, sql: str) -> Any:
        """Execute ``sql``, drain results to avoid USER_CANCELED, return first cell."""
        cur = self.conn.cursor()
        try:
            cur.execute(sql)
            rows = cur.fetchall()
            if not rows or not rows[0]:
                return None
            return _normalize_cell(rows[0][0])
        finally:
            cur.close()

    def probe_active_silver_rebuilds(self) -> dict[str, bool]:
        """Detect running write statements targeting ``silver.*`` tables via Trino runtime."""
        status = {src: False for src in SILVER_SOURCES}
        sql = (
            'SELECT "user", query '
            "FROM system.runtime.queries "
            "WHERE state = 'RUNNING' "
            f"AND strpos(query, '{_PROBE_MARKER}') = 0 "
            f"{_PROBE_MARKER}"
        )
        rows = self.query_dicts(sql, ("user", "query"))
        for row in rows:
            query_no_comments = _SQL_COMMENT_RE.sub(" ", str(row.get("query") or ""))
            query_text = _SQL_STRING_LITERAL_RE.sub("''", query_no_comments).strip()
            if not query_text:
                continue
            # Only consider write statements whose target is the silver schema.
            if not _WRITE_DDL_DML_RE.search(query_text):
                continue
            write_targets = [m.group(1).lower() for m in _SILVER_WRITE_TARGET_RE.finditer(query_text)]
            if not write_targets:
                continue

            user = str(row.get("user") or "").strip().lower()
            for src in SILVER_SOURCES:
                if user == f"src_{src}":
                    status[src] = True
                elif any(t.startswith(f"{src}_") or t == src for t in write_targets):
                    status[src] = True
        return status
