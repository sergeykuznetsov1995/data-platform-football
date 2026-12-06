"""Unit tests for scripts/crossvalidate_fbref_scores.py Trino resource cleanup."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest


pytestmark = pytest.mark.unit

_SCRIPT_PATH = (
    Path(__file__).resolve().parents[3] / "scripts" / "crossvalidate_fbref_scores.py"
)
_SPEC = importlib.util.spec_from_file_location(
    "crossvalidate_fbref_scores", _SCRIPT_PATH
)
assert _SPEC is not None and _SPEC.loader is not None
_MOD = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MOD)


class _Cursor:
    def __init__(self, *, fail_execute: bool = False, fail_close: bool = False):
        self.fail_execute = fail_execute
        self.fail_close = fail_close
        self.closed = False

    def execute(self, _sql: str) -> None:
        if self.fail_execute:
            raise RuntimeError("trino query failed")

    def fetchall(self):
        return [("ENG-Premier League", 10, 10, 10, 0, 0)]

    def close(self) -> None:
        self.closed = True
        if self.fail_close:
            raise ConnectionError("broken cancel stream")


class _Conn:
    def __init__(self, cursor: _Cursor, *, fail_close: bool = False):
        self._cursor = cursor
        self.fail_close = fail_close
        self.closed = False

    def cursor(self) -> _Cursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True
        if self.fail_close:
            raise ConnectionError("broken conn close")


def test_main_closes_cursor_and_connection_on_success(monkeypatch):
    cur = _Cursor()
    conn = _Conn(cur)
    monkeypatch.setattr(_MOD, "get_conn", lambda: conn)
    monkeypatch.setattr(
        "sys.argv", ["crossvalidate_fbref_scores.py", "--source", "espn", "--examples", "0"]
    )

    _MOD.main()

    assert cur.closed is True
    assert conn.closed is True


def test_main_closes_connection_when_query_and_cursor_close_fail(monkeypatch):
    cur = _Cursor(fail_execute=True, fail_close=True)
    conn = _Conn(cur, fail_close=True)
    monkeypatch.setattr(_MOD, "get_conn", lambda: conn)
    monkeypatch.setattr(
        "sys.argv", ["crossvalidate_fbref_scores.py", "--source", "espn"]
    )

    with pytest.raises(SystemExit) as exc_info:
        _MOD.main()

    assert exc_info.value.code == 1
    assert cur.closed is True
    assert conn.closed is True
