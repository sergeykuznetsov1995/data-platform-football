"""Unit tests for identity.trino_client (HTTPS 8443 auth, fail-closed, query helpers) (#2888)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from identity.trino_client import (
    SILVER_SOURCES,
    TrinoQueryClient,
    load_trino_config_from_env,
    open_identity_trino_connection,
    parse_verify_ssl,
)

pytestmark = pytest.mark.unit


def _clean_trino_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "TRINO_HOST",
        "TRINO_PORT",
        "TRINO_USER",
        "TRINO_PASSWORD",
        "TRINO_CATALOG",
        "TRINO_HTTP_SCHEME",
        "TRINO_VERIFY_SSL",
    ):
        monkeypatch.delenv(key, raising=False)


def test_https_8443_default_and_fail_closed_without_password(monkeypatch: pytest.MonkeyPatch):
    _clean_trino_env(monkeypatch)

    with pytest.raises(ValueError, match="TRINO_PASSWORD must be set for HTTPS"):
        load_trino_config_from_env()

    monkeypatch.setenv("TRINO_PASSWORD", "   ")
    with pytest.raises(ValueError, match="TRINO_PASSWORD must be set for HTTPS"):
        load_trino_config_from_env()

    monkeypatch.setenv("TRINO_PASSWORD", "secret-pw")
    cfg = load_trino_config_from_env()
    assert cfg.host == "trino"
    assert cfg.port == 8443
    assert cfg.user == "airflow"
    assert cfg.password == "secret-pw"
    assert cfg.catalog == "iceberg"
    assert cfg.http_scheme == "https"
    assert cfg.verify is False
    assert cfg.session_properties["enable_dynamic_filtering"] == "false"


def test_explicit_http_scheme_and_ssl_verify_parsing(monkeypatch: pytest.MonkeyPatch):
    _clean_trino_env(monkeypatch)
    monkeypatch.setenv("TRINO_HTTP_SCHEME", "http")
    cfg = load_trino_config_from_env()
    assert cfg.http_scheme == "http"
    assert cfg.port == 8080
    assert cfg.password is None

    monkeypatch.setenv("TRINO_HTTP_SCHEME", "ftp")
    with pytest.raises(ValueError, match="Unsupported TRINO_HTTP_SCHEME"):
        load_trino_config_from_env()

    assert parse_verify_ssl(None) is False
    assert parse_verify_ssl("") is False
    assert parse_verify_ssl("false") is False
    assert parse_verify_ssl("0") is False
    assert parse_verify_ssl("true") is True
    assert parse_verify_ssl("1") is True
    assert parse_verify_ssl("/etc/ssl/custom-ca.pem") == "/etc/ssl/custom-ca.pem"


def test_open_identity_trino_connection_passes_basic_auth(monkeypatch: pytest.MonkeyPatch):
    _clean_trino_env(monkeypatch)
    monkeypatch.setenv("TRINO_HOST", "trino.internal")
    monkeypatch.setenv("TRINO_USER", "airflow")
    monkeypatch.setenv("TRINO_PASSWORD", "pw-123")
    monkeypatch.setenv("TRINO_VERIFY_SSL", "/etc/ssl/ca.pem")

    captured: dict = {}

    class _FakeAuth:
        def __init__(self, user: str, password: str) -> None:
            self.user = user
            self.password = password

    def _fake_connect(**kwargs):
        captured.update(kwargs)
        return "conn-obj"

    fake_trino = SimpleNamespace(
        auth=SimpleNamespace(BasicAuthentication=_FakeAuth),
        dbapi=SimpleNamespace(connect=_fake_connect),
    )
    with patch.dict("sys.modules", {"trino": fake_trino}):
        conn = open_identity_trino_connection(catalog="iceberg", schema="identity")

    assert conn == "conn-obj"
    assert captured["host"] == "trino.internal"
    assert captured["port"] == 8443
    assert captured["user"] == "airflow"
    assert captured["catalog"] == "iceberg"
    assert captured["schema"] == "identity"
    assert captured["http_scheme"] == "https"
    assert captured["verify"] == "/etc/ssl/ca.pem"
    assert captured["session_properties"] == {"enable_dynamic_filtering": "false"}
    assert isinstance(captured["auth"], _FakeAuth)
    assert (captured["auth"].user, captured["auth"].password) == ("airflow", "pw-123")


class _FakeCursor:
    def __init__(self, handler) -> None:
        self._handler = handler
        self._rows: list[tuple] = []
        self._pos = 0
        self.closed = False

    def execute(self, sql: str) -> None:
        self._rows = list(self._handler(sql))
        self._pos = 0

    def fetchmany(self, size: int) -> list[tuple]:
        chunk = self._rows[self._pos : self._pos + size]
        self._pos += len(chunk)
        return chunk

    def fetchall(self) -> list[tuple]:
        chunk = self._rows[self._pos :]
        self._pos = len(self._rows)
        return chunk

    def close(self) -> None:
        self.closed = True


class _FakeConn:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._handler)

    def close(self) -> None:
        self.closed = True


def test_trino_query_client_helpers_and_rebuild_probe():
    seen_sql: list[str] = []

    def handler(sql: str):
        seen_sql.append(sql)
        if "FROM demo_tbl" in sql:
            return [
                (1, date(2026, 12, 27), datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc), True, None),
            ]
        if "WHERE id IN" in sql:
            return [(10, "a"), (20, "b")]
        if "SELECT col" in sql:
            return [("k1",), (None,), ("k2",)]
        if "SELECT 1" in sql:
            return [(1,)]
        if "system.runtime.queries" in sql:
            return [
                # Active write by src_fotmob -> must flag fotmob
                ("src_fotmob", "CREATE OR REPLACE TABLE iceberg.silver.fotmob_matches AS SELECT 1"),
                # Read-only SELECT mentioning update column & silver table -> must NOT flag sofascore
                ("airflow", "SELECT updated_at FROM iceberg.silver.sofascore_matches WHERE status = 'ended'"),
                # Comment mentioning create before SELECT -> must NOT flag espn
                ("airflow", "-- create report\nSELECT * FROM iceberg.silver.espn_matches"),
                # Active CTE INSERT into whoscored silver table -> must flag whoscored
                ("airflow", "WITH x AS (SELECT 1) INSERT INTO iceberg.silver.whoscored_matches SELECT * FROM x"),
                # Read-only CTE mentioning 'delete' inside a string literal -> must NOT flag clubelo
                ("airflow", "WITH x AS (SELECT * FROM iceberg.silver.clubelo_club WHERE status = 'delete') SELECT * FROM x"),
                # Gold write reading FROM silver.fbref_matches -> must NOT flag fbref
                ("airflow", "CREATE TABLE iceberg.gold.summary AS SELECT * FROM iceberg.silver.fbref_matches"),
                # Read-only SELECT with string literal 'merge' -> must NOT flag transfermarkt
                ("airflow", "SELECT * FROM iceberg.silver.transfermarkt_clubs WHERE note = 'merge'"),
                # CREATE TABLE IF NOT EXISTS into silver.espn_matches -> must flag espn
                ("airflow", "CREATE TABLE IF NOT EXISTS iceberg.silver.espn_matches (event_id BIGINT)"),
            ]
        return []

    conn = _FakeConn(handler)
    with TrinoQueryClient(conn) as client:
        rows = client.query_dicts("SELECT * FROM demo_tbl", ("id", "d", "ts", "flag", "empty"), batch_size=1)
        assert rows == [
            {
                "id": 1,
                "d": "2026-12-27",
                "ts": "2026-12-27T12:00:00+00:00",
                "flag": True,
                "empty": None,
            }
        ]
        streamed = list(client.iter_dicts("SELECT * FROM demo_tbl", ("id", "d", "ts", "flag", "empty"), batch_size=1))
        assert len(streamed) == 1 and streamed[0][0]["id"] == 1

        batched = client.query_batched(
            "SELECT id, name FROM t WHERE id IN {in_list}",
            ["20", "10", "10", "not_an_int"],
            ("id", "name"),
            is_int=True,
            batch_size=2,
        )
        assert batched == [{"id": 10, "name": "a"}, {"id": 20, "name": "b"}]
        assert "IN (10,20)" in seen_sql[-1]

        assert client.query_column("SELECT col FROM t", batch_size=1) == ["k1", "k2"]
        assert client.query_scalar("SELECT 1") == 1

        rebuilds = client.probe_active_silver_rebuilds()
        assert set(rebuilds.keys()) == set(SILVER_SOURCES)
        assert rebuilds["fotmob"] is True
        assert rebuilds["whoscored"] is True
        assert rebuilds["espn"] is True
        assert rebuilds["sofascore"] is False
        assert rebuilds["fbref"] is False
        assert rebuilds["clubelo"] is False
        assert rebuilds["transfermarkt"] is False

    assert conn.closed is True
