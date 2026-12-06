"""Unit tests for ESPN PaceStore SQLite/lock cleanup and parallel bounded_fetch."""

from __future__ import annotations

import sqlite3
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scrapers.espn.pace_store import PaceStore
from scrapers.espn.parallel import bounded_fetch


@pytest.mark.unit
def test_pace_store_db_closes_connection_when_pragma_fails(tmp_path, monkeypatch) -> None:
    store = PaceStore(tmp_path / "pace.sqlite3")
    closed = MagicMock()

    class BrokenConn:
        def execute(self, sql: str, *args):
            if "PRAGMA synchronous" in sql:
                raise sqlite3.OperationalError("database is locked")
            return MagicMock()

        def close(self) -> None:
            closed()

    monkeypatch.setattr(sqlite3, "connect", lambda *a, **kw: BrokenConn())
    with pytest.raises(sqlite3.OperationalError, match="database is locked"):
        with store.db():
            pass
    closed.assert_called_once()


@pytest.mark.unit
def test_bounded_fetch_isolates_client_flush_failures_and_preserves_generator_exit() -> None:
    flushed: list[int] = []

    def make_client(slot: int):
        def _flush():
            flushed.append(slot)
            if slot == 0:
                raise RuntimeError("raw flush failed")

        return SimpleNamespace(flush=_flush)

    gen = bounded_fetch(
        [10, 20, 30],
        lambda _client, item: item * 2,
        limit=lambda: 2,
        check=lambda: None,
        client_factory=make_client,
    )
    first = next(gen)
    assert first[2] is None
    # Early close triggers GeneratorExit inside bounded_fetch finally: block;
    # flush failure on slot 0 must NOT mask GeneratorExit or skip sibling clients.
    gen.close()
    assert len(flushed) == len(set(flushed)) and 0 in flushed
