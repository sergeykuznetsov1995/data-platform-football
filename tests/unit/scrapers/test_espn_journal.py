"""ESPN request journal: DDL, rows and batched insert (#1500)."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from scrapers.espn import journal
from scrapers.espn.transport_contracts import EndpointType, RequestLedgerEntry


class FakeCursor:
    def __init__(self, log):
        self.log = log

    def execute(self, sql):
        self.log.append(sql)

    def fetchall(self):
        return []

    def close(self):
        pass


class FakeConnection:
    def __init__(self):
        self.statements = []

    def cursor(self):
        return FakeCursor(self.statements)


def _entry(status=200, origin="https://site.web.api.espn.com", error=None):
    return RequestLedgerEntry(
        url_fingerprint="a" * 64,
        endpoint=EndpointType.SUMMARY,
        attempts=1,
        status=status,
        direct_bytes=35000,
        proxy_bytes=0,
        latency_ms=470.5,
        raw_uri=None,
        content_hash=None,
        disposition="success" if status == 200 else "blocked_deferred",
        error=error,
        transport_origin=origin,
        requested_at="2026-09-25T12:00:01.250000+00:00",
        host=origin.split("//")[1],
        lane="live",
        step=0,
        content_encoding="gzip",
        origin_attempts=((origin, status),),
    )


@pytest.mark.unit
def test_ddl_has_every_journal_field_and_date_partition():
    conn = FakeConnection()
    journal.ensure_journal_table(conn)
    ddl = conn.statements[-1]
    assert journal.JOURNAL_TABLE == "iceberg.ops.espn_request_journal_v1"
    assert "CREATE TABLE IF NOT EXISTS iceberg.ops.espn_request_journal_v1" in ddl
    for column in (
        "requested_at",
        "host",
        "lane",
        "step",
        "content_encoding",
        "origin_attempts",
        "status",
        "attempts",
        "direct_bytes",
        "latency_ms",
        "transport_origin",
    ):
        assert f"{column} " in ddl
    assert "partitioning = ARRAY['request_date']" in ddl


@pytest.mark.unit
def test_rows_carry_address_status_and_date():
    rows = journal.journal_rows(
        [_entry(), _entry(403, "https://site.api.espn.com", "it's 403")],
        run_id="run-1",
        task_id="summary",
    )
    assert [(r["host"], r["status"]) for r in rows] == [
        ("site.web.api.espn.com", 200),
        ("site.api.espn.com", 403),
    ]
    assert rows[0]["request_date"] == date(2026, 9, 25)
    assert isinstance(rows[0]["requested_at"], datetime)
    assert rows[0]["origin_attempts"] == '[["https://site.web.api.espn.com", 200]]'


@pytest.mark.unit
def test_flush_inserts_rows_in_one_batch_with_quoting():
    rows = journal.journal_rows(
        [_entry(), _entry(403, "https://site.api.espn.com", "it's 403")],
        run_id="run-1",
        task_id="summary",
    )
    conn = FakeConnection()
    assert journal.flush_journal(conn, rows) == 2
    assert len(conn.statements) == 1
    sql = conn.statements[0]
    assert sql.startswith("INSERT INTO iceberg.ops.espn_request_journal_v1 (")
    assert "DATE '2026-09-25'" in sql
    assert "TIMESTAMP '2026-09-25 12:00:01.250000'" in sql
    assert "'it''s 403'" in sql
    assert sql.count("), (") == 1


@pytest.mark.unit
def test_ops_table_exists_skips_ddl_and_avoids_trino_budget_sleep(tmp_path):
    from datetime import timezone
    from scrapers.espn import attempts, deep_store, history
    from scrapers.espn.trino_budget import BudgetConnection, statement_keys
    from scrapers.whoscored.trino_budget import TrinoBudget

    existing = {
        "espn_request_journal_v1",
        "espn_http_attempt_v1",
        "espn_history_queue_v1",
        "espn_depth_v1",
        "espn_deep_retry_v1",
        "espn_deep_player_retry_v1",
    }
    executed: list[str] = []

    class MetadataCursor:
        def __init__(self):
            self._rows = []

        def execute(self, sql):
            executed.append(sql)
            if "information_schema.tables" in sql:
                for name in existing:
                    if f"table_name = '{name}'" in sql:
                        self._rows = [(name,)]
                        return
                self._rows = []
            else:
                self._rows = []

        def fetchall(self):
            return list(self._rows)

        def close(self):
            pass

    class MetadataConn:
        def cursor(self):
            return MetadataCursor()

    now = [1000.0]
    sleeps: list[float] = []
    budget = TrinoBudget(tmp_path / "budget", clock=lambda: now[0], sleep=lambda s: (sleeps.append(s), now.__setitem__(0, now[0] + s)))
    conn = BudgetConnection(MetadataConn(), budget, "iceberg")

    journal.ensure_journal_table(conn)
    history.ensure_queue_table(conn)
    deep_store.ensure_depth_table(conn)

    # All existing ops tables skip CREATE TABLE IF NOT EXISTS (0 commits, 0 sleeps).
    assert all("CREATE TABLE" not in sql for sql in executed)
    assert all(statement_keys(sql) == set() for sql in executed)
    assert sleeps == []

    # AttemptJournal.flush on an existing table emits MERGE directly without DDL -> 0s sleep.
    aj = attempts.AttemptJournal(tmp_path / "attempts.sqlite3")
    aid = aj.begin(
        run_id="r1", task_id="t1", requested_at=datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc),
        origin="https://site.web.api.espn.com", endpoint="summary", lane="history", step=1,
    )
    aj.finish(aid, status=200, timeout=False, http_ms=42.0, direct_bytes=1234)
    executed.clear()
    assert aj.flush(conn) == 1
    assert all("CREATE TABLE" not in sql for sql in executed)
    assert any(sql.startswith("MERGE INTO iceberg.ops.espn_http_attempt_v1") for sql in executed)
    assert sleeps == []
