"""Unit tests for surviving daily/history measurement and policy-expiry CLI logic."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json

import duckdb
import pytest
import sqlglot

from dags.scripts import transfermarkt_daily_report as cli
from dags.utils import transfermarkt_daily_measure as measure
from tests.unit.utils.test_transfermarkt_denominator_registry import (
    _competition,
    _edition,
    _joined_row,
)

DAY = "2026-10-08"
START = datetime(2026, 10, 7, 21, tzinfo=timezone.utc)
AS_OF = START + timedelta(days=2)


def _denominator(*extra):
    rows = (
        {
            "competition_id": "GB1",
            "live": True,
            "competition_class": "core_club",
            "tier": 1,
        },
        *extra,
    )
    registry = [
        _joined_row(_competition(r["competition_id"]), _edition(r["competition_id"], "2026"))
        for r in rows
    ]
    return measure.daily_denominator(rows, registry, denominator_version="v1")


def _sample_report():
    return {
        "measurement_version": measure.VERSION,
        "day_start": START.isoformat(),
        "day_end": (START + timedelta(days=1)).isoformat(),
        "as_of": AS_OF.isoformat(),
        "denominator": 2,
        "checked_editions": 1,
        "coverage_pct": 50.0,
        "mature_changes": 0,
        "timely_changes": 0,
        "detection_freshness_pct": None,
        "cohort_finalized": True,
        "site_freshness_status": "not_proven",
    }


def test_moscow_day_boundaries_and_time_validation():
    assert measure.day_bounds(DAY) == (START, START + timedelta(days=1))
    with pytest.raises(measure.MeasurementError, match="timezone"):
        measure.utc("2026-10-08T12:00:00")
    with pytest.raises(measure.MeasurementError, match="predates"):
        measure.build_daily_measure_sql(
            _denominator(), DAY, as_of=START - timedelta(seconds=1)
        )


@pytest.mark.parametrize(
    "name",
    [
        "standing_approval_policy.json",
        "standing_registry_policy.json",
        "achievements_standing_approval_policy.json",
    ],
)
@pytest.mark.parametrize("days", [29, 30, 31, 0, -1])
def test_cli_policy_expiry_uses_current_clock(tmp_path, monkeypatch, capsys, name, days):
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    policy_dir = tmp_path / "dags" / "configs" / "transfermarkt"
    policy_dir.mkdir(parents=True)
    for source in (cli.ROOT / "dags" / "configs" / "transfermarkt").glob("*standing*policy.json"):
        body = json.loads(source.read_text())
        expires = now + timedelta(days=days if source.name == name else 60)
        body["expires_at"] = expires.isoformat()
        (policy_dir / source.name).write_text(json.dumps(body))
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    monkeypatch.setattr(cli, "_utc_now", lambda: now, raising=False)
    path = tmp_path / "report.json"
    path.write_text(json.dumps(_sample_report(), default=str))
    assert cli.main(["--day", DAY, "--as-of", AS_OF.isoformat(), "--report-json", str(path)]) == 0
    summary = json.loads(capsys.readouterr().out)["summary"]
    assert ("ТРЕВОГА" in summary) == (days < 30)
    if days < 30:
        assert name in summary
        assert (now + timedelta(days=days)).isoformat() in summary
        assert ("истекла" in summary) == (days <= 0)


@pytest.mark.parametrize("fault", ["missing", "json", "schema", "encoding"])
def test_cli_policy_read_error_is_visible(tmp_path, monkeypatch, capsys, fault):
    policy_dir = tmp_path / "dags" / "configs" / "transfermarkt"
    policy_dir.mkdir(parents=True)
    for source in (cli.ROOT / "dags" / "configs" / "transfermarkt").glob("*standing*policy.json"):
        (policy_dir / source.name).write_bytes(source.read_bytes())
    name = "standing_approval_policy.json"
    path = policy_dir / name
    if fault == "missing":
        path.unlink()
    else:
        path.write_bytes({"json": b"{", "schema": b"{}", "encoding": b"\xff"}[fault])
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    monkeypatch.setattr(cli, "_utc_now", lambda: datetime(2026, 10, 28, tzinfo=timezone.utc), raising=False)
    report = tmp_path / "report.json"
    report.write_text(json.dumps(_sample_report(), default=str))
    assert cli.main(["--day", DAY, "--as-of", AS_OF.isoformat(), "--report-json", str(report)]) == 0
    summary = json.loads(capsys.readouterr().out)["summary"]
    assert f"ТРЕВОГА: {name}: ошибка чтения политики" in summary


@pytest.mark.parametrize("dq_input", ["--dq-json", "--dq-state-root"])
@pytest.mark.parametrize(
    "completed,status,override,expected",
    [
        (True, "RED", {}, "RED"),
        (False, "RED", {}, "RED (неполная проверка)"),
        (False, "GREEN", {}, "unknown"),
        (True, "RED", {"day_msk": "2026-10-07"}, "unknown"),
        (True, "RED", {"version": "old"}, "unknown"),
        (True, "RED", {"cutoff_at": (AS_OF + timedelta(seconds=1)).isoformat()}, "unknown"),
    ],
)
def test_cli_sql_failure_preserves_independent_dq(
    tmp_path, monkeypatch, capsys, dq_input, completed, status, override, expected
):
    from dags.utils.transfermarkt_daily_dq import VERSION

    def fail(*args, **kwargs):
        raise RuntimeError("query failed: private connection details")

    monkeypatch.setattr(cli, "execute_measure", fail)
    path = tmp_path / f"{DAY}.json"
    dq = {
        "day_msk": DAY,
        "version": VERSION,
        "completed": completed,
        "status": status,
        "cutoff_at": START.isoformat(),
    }
    dq.update(override)
    path.write_text(json.dumps(dq))
    result = cli.main(
        [
            "--day",
            DAY,
            "--as-of",
            AS_OF.isoformat(),
            "--execute",
            dq_input,
            str(path if dq_input == "--dq-json" else tmp_path),
        ]
    )
    output = json.loads(capsys.readouterr().out)
    assert result == 1
    assert output["report"] is None
    assert output["status"] == "not_measured"
    assert "не измерено" in output["summary"]
    assert "охват 0/" not in output["summary"]
    assert "private connection details" not in json.dumps(output)
    assert output["summary"].endswith(f"Bronze DQ {expected}")


@pytest.mark.parametrize("fault", [None, "journal", "sql", "zero", "two"])
def test_cli_executes_promoted_registry_daily_select(tmp_path, monkeypatch, capsys, fault):
    from dags.utils import transfermarkt_native_v2 as native
    from dags.utils.transfermarkt_denominator_registry import build_promoted_registry_query
    from scrapers.transfermarkt.denominator import COLUMNS, load_denominator

    path = tmp_path / "denominator.tsv"
    path.write_text(
        "\t".join(COLUMNS)
        + "\n"
        + "".join(
            "\t".join(
                [cid, "League", "England", "UEFA", "1", "core_club", "wettbewerb", "1", "2026", "", "", "", "", "rule:default"]
            )
            + "\n"
            for cid in ("GB1", "MISSING")
        )
    )
    registry = [_joined_row(_competition("GB1"), _edition("GB1", "2026"))]
    snapshot = measure.daily_denominator(
        load_denominator(path).rows.values(),
        registry,
        denominator_version=hashlib.sha256(path.read_bytes()).hexdigest(),
    )
    expected_sql, expected_params = measure.build_daily_measure_sql(snapshot, DAY, as_of=AS_OF)
    report = {
        **_sample_report(),
        "denominator_version": snapshot.denominator_version,
        "report_day": DAY,
    }

    class Cursor:
        closed = False

        def execute(self, sql, params=()):
            statements.append((sql, params))
            if len(statements) == 1:
                assert sql == build_promoted_registry_query(current_only=True)
                values = registry
            else:
                assert (sql, params) == (expected_sql, expected_params)
                if fault in {"journal", "sql"}:
                    raise RuntimeError("TABLE_NOT_FOUND" if fault == "journal" else "query failed")
                values = [] if fault == "zero" else [report] * (2 if fault == "two" else 1)
            self.description = [(key,) for key in (values[0] if values else report)]
            self.rows = [tuple(value.values()) for value in values]

        def fetchall(self):
            return self.rows

        def close(self):
            self.closed = True

    class Connection:
        closed = False

        def cursor(self):
            return cursor

        def close(self):
            self.closed = True

    statements = []
    cursor, connection = Cursor(), Connection()
    monkeypatch.setattr(native, "connect", lambda: connection)
    result = cli.main(["--day", DAY, "--as-of", AS_OF.isoformat(), "--execute", "--denominator", str(path)])
    output = json.loads(capsys.readouterr().out)
    assert len(statements) == 2
    assert cursor.closed and connection.closed
    if fault:
        assert result == 1
        assert output["report"] is None
        assert output["status"] == "not_measured"
        assert "не измерено" in output["summary"]
        assert "охват 0/" not in output["summary"]
    else:
        assert result == 0
        assert output["report"]["denominator"] == 2
        assert output["report"]["checked_editions"] == 1
        assert output["report"]["coverage_pct"] == 50
        assert snapshot.blocked_competitions[0][0] == "MISSING"
        assert output["summary"] == measure.format_daily_summary(report)


def execute_history(scopes=(), attempts=(), batches=(), *, day=DAY):
    sql, params = measure.build_history_day_sql(day, as_of=AS_OF)
    con = duckdb.connect()
    con.execute("CREATE SCHEMA ops")
    con.execute(
        "CREATE TABLE ops.transfermarkt_backfill_scope_v1 (status VARCHAR, updated_at TIMESTAMP)"
    )
    con.execute(
        "CREATE TABLE ops.transfermarkt_backfill_attempt_v1 "
        "(raw_evidence_ids_json VARCHAR, source_observed_at TIMESTAMP, finished_at TIMESTAMP)"
    )
    con.execute(
        "CREATE TABLE ops.transfermarkt_backfill_batch_v1 "
        "(record_json VARCHAR, claimed_at TIMESTAMP)"
    )
    for status, updated_at in scopes:
        con.execute(
            "INSERT INTO ops.transfermarkt_backfill_scope_v1 (status, updated_at) VALUES (?, ?)",
            (status, updated_at.replace(tzinfo=None)),
        )
    for evidence, observed_at, finished_at in attempts:
        con.execute(
            "INSERT INTO ops.transfermarkt_backfill_attempt_v1 "
            "(raw_evidence_ids_json, source_observed_at, finished_at) VALUES (?, ?, ?)",
            (
                json.dumps(evidence),
                observed_at and observed_at.replace(tzinfo=None),
                finished_at.replace(tzinfo=None),
            ),
        )
    for streams, claimed_at in batches:
        record = {"scope_stream_ids": streams} if streams else {}
        con.execute(
            "INSERT INTO ops.transfermarkt_backfill_batch_v1 (record_json, claimed_at) VALUES (?, ?)",
            (json.dumps(record), claimed_at.replace(tzinfo=None)),
        )
    executable = sqlglot.transpile(sql.replace("iceberg.ops.", "ops."), read="trino", write="duckdb")[0]
    try:
        cursor = con.execute(executable, params)
        return dict(zip([item[0] for item in cursor.description], cursor.fetchone()))
    finally:
        con.close()


def test_history_day_counts_completed_editions_new_requests_and_streams():
    inside, before, after = START + timedelta(hours=2), START - timedelta(hours=1), START + timedelta(days=1, hours=1)
    report = execute_history(
        scopes=[
            ("complete", inside),
            ("complete", inside),
            ("complete", before),
            ("running", inside),
            ("complete", after),
        ],
        attempts=[
            (["e1"], before, before),
            (["e1", "e2", "e3"], inside, inside),
            (["e4"], after, after),
            (["e5"], START + timedelta(days=1) - timedelta(minutes=5), START + timedelta(days=1, minutes=10)),
            (["e6"], None, inside),
        ],
        batches=[
            ({"s1": "history-0", "s2": "history-1"}, inside),
            ({"s3": "history-0"}, inside),
            ({"s4": "history-2"}, before),
            (None, inside),
        ],
    )
    assert (report["editions"], report["requests"], report["streams"]) == (2, 4, 2)
    summary = measure.format_history_summary({**report, "report_day": DAY})
    assert summary == (
        f"Transfermarkt история {DAY} МСК: изданий 2 (цель ≥ 57), "
        "запросов 4 (ориентир 16,5 тыс.; ±1 попытка на границе суток), потоков активных 2"
    )


def test_history_day_dates_a_midnight_straddling_attempt_by_its_last_request():
    midnight = START + timedelta(days=1)
    attempt = (["m1", "m2"], midnight + timedelta(minutes=5), midnight + timedelta(minutes=10))
    assert execute_history(attempts=[attempt])["requests"] == 0
    assert execute_history(attempts=[attempt], day="2026-10-09")["requests"] == 2


@pytest.mark.parametrize("fault", [None, "sql", "two"])
def test_cli_history_reads_journal_and_hides_errors(monkeypatch, capsys, fault):
    from dags.utils import transfermarkt_native_v2 as native

    expected = measure.build_history_day_sql(DAY, as_of=AS_OF.isoformat())
    row = {"editions": 3, "requests": 900, "streams": 2}

    class Cursor:
        def execute(self, sql, params=()):
            assert (sql, params) == expected
            if fault == "sql":
                raise RuntimeError("private connection details")
            self.description = [(key,) for key in row]
            self.rows = [tuple(row.values())] * (2 if fault == "two" else 1)

        def fetchall(self):
            return self.rows

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    monkeypatch.setattr(native, "connect", lambda: Connection())
    result = cli.main(["--day", DAY, "--as-of", AS_OF.isoformat(), "--history"])
    output = json.loads(capsys.readouterr().out)
    if fault:
        assert result == 1 and output["report"] is None
        assert output["summary"] == f"Transfermarkt история {DAY} МСК: не измерено — ошибка чтения журнала истории"
    else:
        assert result == 0
        assert output["summary"] == measure.format_history_summary({**row, "report_day": DAY})
        assert "цель ≥ 57" in output["summary"] and "16,5 тыс." in output["summary"]
