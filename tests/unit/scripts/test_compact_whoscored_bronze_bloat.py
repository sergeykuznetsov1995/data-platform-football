"""Unit tests for ``scripts/compact_whoscored_bronze_bloat.py``."""

from __future__ import annotations

from contextlib import contextmanager

import pytest

import scripts.compact_whoscored_bronze_bloat as tool


class _FakeBudget:
    def __init__(self) -> None:
        self.keys: list[list[str]] = []
        self._active: set[str] = set()

    @contextmanager
    def statement(self, keys, *, rejected=None):
        key_list = list(keys)
        for key in key_list:
            if key in self._active:
                raise AssertionError(f"nested budget reservation deadlock: {key}")
        self.keys.append(key_list)
        self._active.update(key_list)
        try:
            yield
        finally:
            self._active.difference_update(key_list)


class _FakeRepo:
    def __init__(self) -> None:
        self.locked: list[tuple[str, ...]] = []

    @contextmanager
    def _commit_locks(self, keys):
        self.locked.append(tuple(keys))
        yield


class _FakeTrino:
    def __init__(
        self,
        *,
        mismatch_post: bool = False,
        leftover_deletes: bool = False,
        profile_grow: bool = False,
        profile_lost_players: int = 0,
    ) -> None:
        self.budget = _FakeBudget()
        self.executed: list[str] = []
        self.queries: list[str] = []
        self.mismatch_post = mismatch_post
        self.leftover_deletes = leftover_deletes
        self.profile_grow = profile_grow
        self.profile_lost_players = profile_lost_players
        self._fp_calls = 0

    def execute_query(self, sql: str):
        self.queries.append(sql)
        if "$properties" in sql:
            return [("123456789",)]
        if "FOR VERSION AS OF" in sql:
            return [(self.profile_lost_players,)]
        if "SELECT content, count(*)" in sql:
            if self._fp_calls >= 1 and "rollback" not in " ".join(self.executed).lower():
                if self.leftover_deletes:
                    return [(0, 1, 10, 1024), (1, 1, 2, 128)]
                return [(0, 1, 10, 1024)]
            return [(0, 5, 50, 5120), (1, 2, 20, 1024)]
        if "HAVING sum(CASE WHEN content <> 0" in sql:
            return [("L", "2526", 5, 2, 50, 20, 6144)]
        if "whoscored_scope_ingest_latest_success" in sql:
            return [("L", "2526", "wss2-win-a"), ("L", "2526", "wss2-win-b")]
        if "whoscored_scope_ingest_manifest" in sql:
            return [("L", "2526", "wss2-stage-win")]
        if "whoscored_catalog_manifest" in sql:
            return [("wscat-cur", "wscat-prev")]
        if "SELECT count(*) FROM iceberg.bronze." in sql and " WHERE " in sql:
            return [(40,)]
        if "to_hex(checksum(CAST(game_id" in sql or "to_hex(checksum(CAST(entity_key" in sql:
            self._fp_calls += 1
            if self.mismatch_post and self._fp_calls >= 2:
                return [("L", "2526", 9, 9, "DEAD", "BEEF")]
            return [("L", "2526", 10, 10, "AAAA", "BBBB")]
        if "to_hex(checksum(CAST(record_key" in sql:
            self._fp_calls += 1
            return [(10, 10, "AAAA", "BBBB")]
        if "to_hex(checksum(CAST(player_id" in sql:
            self._fp_calls += 1
            if self.profile_grow and self._fp_calls >= 2:
                return [(12, 12, "NEW")]
            return [(10, 10, "OLD")]
        if "WHERE content <> 0 AND" in sql:
            return [("L", "2526", 1)] if self.leftover_deletes else []
        if "SELECT count(*) FROM iceberg.bronze." in sql and "_current" in sql:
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


def test_execute_scope_snapshot_nests_locks_in_commit_order_and_protects_all_winners():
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
    # Outer scope locks MUST precede inner scope-table lock to prevent AB-BA deadlock.
    assert repo.locked == [
        ("scope:L:2526:season", "scope:L:2526:schedule"),
        ("scope-table:whoscored_schedule",),
    ]
    assert trino.budget.keys == [
        ["commit:iceberg.bronze.whoscored_schedule"],
        ["commit:iceberg.bronze.whoscored_schedule"],
    ]
    assert "'wss2-win-a'" in trino.executed[0] and "'wss2-win-b'" in trino.executed[0]
    assert "EXECUTE optimize(file_size_threshold => '1GB')" in trino.executed[1]


def test_execute_stage_feed_holds_scope_stage_lock_before_table_lock():
    repo = _FakeRepo()
    trino = _FakeTrino()
    receipt = tool.run_execute_compaction(
        repo=repo,
        trino=trino,
        table="whoscored_player_stage_stats",
        max_partitions=1,
        rejected=lambda _exc: False,
    )
    assert receipt["status"] == "success"
    assert repo.locked == [
        ("scope:L:2526:stages", "scope-stage:L:2526"),
        ("scope-table:whoscored_player_stage_stats",),
    ]


def test_execute_catalog_keeps_current_and_parent_batches():
    repo = _FakeRepo()
    trino = _FakeTrino()
    receipt = tool.run_execute_compaction(
        repo=repo,
        trino=trino,
        table="whoscored_stages",
        rejected=lambda _exc: False,
    )
    assert receipt["status"] == "success"
    assert repo.locked == [("catalog",)]
    assert any("iceberg.bronze.whoscored_catalog_manifest" in q for q in trino.queries)
    assert not any("whoscored_catalog_ingest_manifest" in q for q in trino.queries)
    assert "'wscat-cur'" in trino.executed[0] and "'wscat-prev'" in trino.executed[0]


def test_execute_profiles_performs_zero_deletes_and_checks_non_shrink_on_growth():
    repo = _FakeRepo()
    trino = _FakeTrino(profile_grow=True, profile_lost_players=0)
    receipt = tool.run_execute_compaction(
        repo=repo,
        trino=trino,
        table="whoscored_player_profile_versions",
        rejected=lambda _exc: False,
    )
    assert receipt["status"] == "success"
    assert receipt["rolled_back"] is False
    assert receipt["concurrent_appends_detected"] is True
    assert receipt["lost_players_vs_pre_snapshot"] == 0
    assert any("FOR VERSION AS OF 123456789" in q for q in trino.queries)
    assert not any(sql.startswith("DELETE ") for sql in trino.executed)
    assert not any("rollback_to_snapshot" in sql for sql in trino.executed)

    trino_lost = _FakeTrino(profile_grow=True, profile_lost_players=1)
    receipt_lost = tool.run_execute_compaction(
        repo=repo,
        trino=trino_lost,
        table="whoscored_player_profile_versions",
        rejected=lambda _exc: False,
    )
    assert receipt_lost["status"] == "rolled_back"
    assert receipt_lost["rolled_back"] is True
    assert receipt_lost["reason"] == "lost 1 players vs pre-snapshot"
    assert any(
        "CALL iceberg.system.rollback_to_snapshot('bronze', 'whoscored_player_profile_versions', 123456789)"
        in sql
        for sql in trino_lost.executed
    )


def test_execute_rolls_back_snapshot_on_fingerprint_mismatch_or_leftover_deletes():
    for kwargs, expected_reason in (
        ({"mismatch_post": True}, "fingerprint mismatch"),
        ({"leftover_deletes": True}, "delete files remain"),
    ):
        repo = _FakeRepo()
        trino = _FakeTrino(**kwargs)
        receipt = tool.run_execute_compaction(
            repo=repo,
            trino=trino,
            table="whoscored_schedule",
            rejected=lambda _exc: False,
        )
        assert receipt["status"] == "rolled_back"
        assert receipt["rolled_back"] is True
        assert receipt["reason"] == expected_reason
        assert any(
            "CALL iceberg.system.rollback_to_snapshot('bronze', 'whoscored_schedule', 123456789)"
            in sql
            for sql in trino.executed
        )


def test_commit_write_bypasses_whoscored_trino_double_budget_on_delete(monkeypatch):
    from scrapers.base.trino_manager import TrinoTableManager
    from scrapers.whoscored.trino import WhoScoredTrinoManager

    calls: list[tuple[str, bool]] = []

    def _fake_base_execute(self, sql, fetch=False, params=None, *, replay_safe=True):
        calls.append((sql, replay_safe))
        return None

    monkeypatch.setattr(TrinoTableManager, "_execute", _fake_base_execute)
    mgr = WhoScoredTrinoManager.__new__(WhoScoredTrinoManager)
    mgr.catalog = "iceberg"
    mgr.budget = _FakeBudget()
    sql = "DELETE FROM iceberg.bronze.whoscored_competitions WHERE 1=0"

    tool._commit_write(
        mgr,
        "whoscored_competitions",
        sql,
        rejected=lambda _exc: False,
    )

    assert mgr.budget.keys == [["commit:iceberg.bronze.whoscored_competitions"]]
    assert calls == [(sql, False)]
