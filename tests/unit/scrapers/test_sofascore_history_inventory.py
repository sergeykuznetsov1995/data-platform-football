"""Unit tests for SofaScore history inventory Trino cursor lifecycle."""

from __future__ import annotations

import json
import pytest

from scrapers.sofascore import history_inventory


class _RecordingCursor:
    def __init__(self, *, fail_second: bool = False) -> None:
        self.executed: list[tuple[str, object]] = []
        self.closed = False
        self._fail_second = fail_second

    def execute(self, sql: str, params: object = None) -> None:
        self.executed.append((sql, params))
        if self._fail_second and len(self.executed) == 2:
            raise RuntimeError("july query failed")

    def fetchall(self) -> list[tuple]:
        return []

    def close(self) -> None:
        self.closed = True
        if self._fail_second:
            raise RuntimeError("cancel failed")


class _RecordingConnection:
    def __init__(self, cursor: _RecordingCursor) -> None:
        self._cursor = cursor
        self.closed = False

    def cursor(self) -> _RecordingCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


@pytest.mark.unit
def test_collect_closes_cursor_and_connection_on_success(tmp_path, monkeypatch):
    registry = tmp_path / "tournaments.json"
    registry.write_text(json.dumps({"tournaments": {}}), encoding="utf-8")
    checkpoint = tmp_path / "controller.json"
    snapshot = {"campaign_id": "c1", "tournaments": []}

    cursor = _RecordingCursor()
    conn = _RecordingConnection(cursor)
    monkeypatch.setattr(history_inventory, "verified_schedules", lambda _d: set())
    monkeypatch.setattr(
        history_inventory,
        "from_rows",
        lambda *_a, **_k: {"scopes": 0},
    )

    result = history_inventory.collect(
        snapshot,
        result_dir=str(tmp_path),
        checkpoint_path=str(checkpoint),
        registry_path=str(registry),
        connect=lambda: conn,
    )

    assert result == {"scopes": 0}
    assert cursor.closed is True
    assert conn.closed is True


@pytest.mark.unit
def test_collect_closes_cursor_and_connection_on_query_failure(tmp_path):
    registry = tmp_path / "tournaments.json"
    registry.write_text(json.dumps({"tournaments": {}}), encoding="utf-8")
    checkpoint = tmp_path / "controller.json"
    snapshot = {"campaign_id": "c1", "tournaments": []}

    cursor = _RecordingCursor(fail_second=True)
    conn = _RecordingConnection(cursor)

    with pytest.raises(RuntimeError, match="july query failed"):
        history_inventory.collect(
            snapshot,
            result_dir=str(tmp_path),
            checkpoint_path=str(checkpoint),
            registry_path=str(registry),
            connect=lambda: conn,
        )

    assert cursor.closed is True
    assert conn.closed is True
