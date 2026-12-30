"""Unit tests for ``scripts/compact_whoscored_bronze_bloat.py``."""

from __future__ import annotations

from contextlib import contextmanager

import pytest

import scripts.compact_whoscored_bronze_bloat as tool


class _FakeBudget:
    def __init__(self) -> None:
        self.keys: list[list[str]] = []

    @contextmanager
    def statement(self, keys, *, rejected=None):
        self.keys.append(list(keys))
        yield


class _FakeRepo:
    def __init__(self) -> None:
        self.locked: list[tuple[str, ...]] = []

    @contextmanager
    def _commit_locks(self, keys):
        self.locked.append(tuple(keys))
        yield


class _FakeTrino:
    def __init__(self, *, mismatch_post: bool = False) -> None:
        self.budget = _FakeBudget()
        self.executed: list[str] = []
        self.queries: list[str] = []
        self.mismatch_post = mismatch_post
        self._fp_calls = 0

    def execute_query(self, sql: str):
        self.queries.append(sql)
        if "$properties" in sql:
            return [("123456789",)]
        if "SELECT content, count(*)" in sql:
            if self._fp_calls >= 1 and "rollback" not in " ".join(self.executed).lower():
                return [(0, 1, 10, 1024)]
            return [(0, 5, 50, 5120), (1, 2, 20, 1024)]
        if "HAVING sum(CASE WHEN content <> 0" in sql:
            return [("L", "2526", 5, 2, 50, 20, 6144)]
        if "whoscored_scope_ingest_latest_success" in sql:
            return [("L", "2526", "wss2-win-a"), ("L", "2526", "wss2-win-b")]
        if "SELECT count(*) FROM iceberg.bronze.whoscored_schedule WHERE" in sql:
            return [(40,)]
        if "to_hex(checksum(CAST(game_id" in sql:
            self._fp_calls += 1
            if self.mismatch_post and self._fp_calls >= 2:
                return [("L", "2526", 9, 9, "DEAD", "BEEF")]
            return [("L", "2526", 10, 10, "AAAA", "BBBB")]
        if "WHERE content <> 0 AND" in sql:
            return []
        if "SELECT count(*) FROM iceberg.bronze.whoscored_schedule_current" in sql:
            return [(10,)]
        return []

    def _execute(self, sql: str) -> None:
        self.executed.append(sql)


def test_execute_requires_explicit_table():
    with pytest.raises(SystemExit) as exc:
        tool.main(["--execute"])
    assert exc.value.code == 2


def test_dry_run_audit_is_read_only():
    trino = _FakeTrino()
    report = tool.run_dry_run_audit(trino, ("whoscored_schedule",))
    assert report["mode"] == "dry-run"
    assert trino.executed == []
    entry = report["tables"]["whoscored_schedule"]
    assert entry["bloat_ratio"] == 5.0
    assert entry["candidate_count"] == 1


def test_execute_scope_snapshot_locks_budgets_and_protects_all_winners():
    repo = _FakeRepo()
    trino = _FakeTrino()
    receipt = tool.run_execute_compaction(
        repo=repo,
        trino=trino,
        table="whoscored_schedule",
        max_partitions=1,
        rejected=lambda _exc: False,
    )
    assert receipt["status"] == "success"
    assert receipt["rolled_back"] is False
    assert receipt["expire_snapshots_run"] is False
    assert receipt["remove_orphan_files_run"] is False
    assert repo.locked == [
        ("scope:L:2526:season", "scope-table:whoscored_schedule")
    ]
    assert trino.budget.keys == [
        ["commit:iceberg.bronze.whoscored_schedule"],
        ["commit:iceberg.bronze.whoscored_schedule"],
    ]
    assert "'wss2-win-a'" in trino.executed[0] and "'wss2-win-b'" in trino.executed[0]
    assert "EXECUTE optimize(file_size_threshold => '1GB')" in trino.executed[1]


def test_execute_rolls_back_snapshot_on_fingerprint_mismatch():
    repo = _FakeRepo()
    trino = _FakeTrino(mismatch_post=True)
    receipt = tool.run_execute_compaction(
        repo=repo,
        trino=trino,
        table="whoscored_schedule",
        rejected=lambda _exc: False,
    )
    assert receipt["status"] == "rolled_back"
    assert receipt["rolled_back"] is True
    assert any(
        "CALL iceberg.system.rollback_to_snapshot('bronze', 'whoscored_schedule', 123456789)"
        in sql
        for sql in trino.executed
    )
