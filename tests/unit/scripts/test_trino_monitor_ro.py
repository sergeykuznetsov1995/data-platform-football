"""No Docker, credentials, or network: exercise the gate and transport contracts."""
import contextlib
from datetime import date, datetime, timezone
import io
import subprocess
import sys
from types import SimpleNamespace

import pytest

from scripts.ops import trino_monitor_ro as client


@pytest.mark.parametrize("sql", [
    "SHOW TABLES FROM iceberg.bronze LIKE 'clubelo%'",
    "SHOW TABLES FROM iceberg.ops LIKE 'understat_ingest_%'",
    "SHOW TABLES FROM iceberg.bronze",
    "SELECT to_iso8601(current_timestamp AT TIME ZONE 'UTC')",
    "SELECT 1", "\n-- monitor\nSELECT '; DELETE FROM x'",
    "WITH x AS (SELECT 1 AS n) SELECT count_if(n > 0) FROM x",
    "SELECT cast(NULL AS varchar) UNION ALL SELECT '__sentinel__'",
    'SELECT count(*) FROM iceberg.bronze."table$snapshots"',
])
def test_accepts_monitor_queries(sql):
    client.validate_sql(sql)


def test_fbref_daily_fotmob_queries_pass_monitor_policy(monkeypatch):
    from scripts.report_fbref_daily import collect_snapshot, host_trino

    validated = []

    def run(argv, **kwargs):
        query = argv[1]
        client.validate_sql(query)
        validated.append("catalog" if "fotmob_competition_seasons" in query else "manifest")
        return SimpleNamespace(stdout=",".join(["fbref_report_end"] * 5) + "\n")

    def pg(query):
        if "competition_registry" in query:
            return {"competitions": [{"competition_id": "9", "name": "Example", "gender": "male"}]}
        return []

    def trino(query):
        # Both FotMob queries read the manifest, including the catalog join.
        return host_trino(query) if "iceberg.bronze.fotmob_ingest_manifest" in query else []

    monkeypatch.setattr(subprocess, "run", run)
    result = collect_snapshot(pg, trino, day=date(2026, 10, 7),
                              as_of=datetime(2026, 10, 9, tzinfo=timezone.utc),
                              mapping={"9": {"fotmob_ids": ["47"]}})
    assert result["errors"] == []
    assert sorted(validated) == ["catalog", "manifest"]
    assert result["fotmob_seasons"] == result["fotmob_phase_catalog"] == []


@pytest.mark.parametrize("sql", [
    "SHOW TABLES FROM iceberg.bronze; DELETE FROM t",
    "SHOW TABLES FROM iceberg.bronze LIKE 'x'; SELECT 1",
    "SHOW CREATE TABLE x", "DESCRIBE x",
    "SHOW TABLES FROM iceberg.bronze LIKE 'unterminated",
    "SELECT system.to_iso8601(current_timestamp)",
    "", "-- empty", "SELECT 1; DELETE FROM x", "DELETE FROM x",
    "WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x",
    "SELECT * INTO x FROM y", "CALL system.flush_metadata_cache()",
    "EXPLAIN ANALYZE DELETE FROM x", "CREATE TABLE x AS SELECT 1",
    "SELECT unknown_side_effect()", "SELECT system.query('DELETE FROM x')",
    "SELECT * FROM TABLE(system.query(query => 'DELETE FROM x'))",
    "SELECT 1; SELECT 2", "SELECT * FROM",
])
def test_rejects_before_transport(sql, monkeypatch, capsys):
    def unexpected(*args, **kwargs):
        pytest.fail("transport must not be invoked")
    monkeypatch.setattr(client.subprocess, "run", unexpected)
    assert client.main([sql]) == 2
    assert capsys.readouterr().out == ""


def test_csv_contract_and_container_configuration(monkeypatch):
    class Cursor:
        def execute(self, sql):
            assert sql == "SELECT 1"
        def fetchall(self):
            return [(None, 'a,"b', 42)]
        def close(self):
            pass
    class Connection:
        def cursor(self):
            return Cursor()
        def close(self):
            pass
    def connect(**kwargs):
        assert kwargs["max_attempts"] == 1
        assert kwargs["request_timeout"] == 30
        assert kwargs["session_properties"]["query_max_run_time"] == "840s"
        return Connection()
    monkeypatch.setitem(sys.modules, "trino", SimpleNamespace(dbapi=SimpleNamespace(connect=connect)))
    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    monkeypatch.setattr(sys, "argv", ["-c", "SELECT 1"])
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        exec(client.REMOTE_SCRIPT, {})
    assert output.getvalue() == '"","a,""b","42"\n'


@pytest.mark.parametrize("result", [
    SimpleNamespace(returncode=1, stdout='"partial"', stderr="SECRET"),
    SimpleNamespace(returncode=0, stdout="", stderr="SECRET"),
    subprocess.TimeoutExpired("docker", 210), OSError("SECRET"),
])
def test_transport_failure_never_emits_partial_data_or_details(result, monkeypatch, capsys):
    def run(*args, **kwargs):
        if isinstance(result, Exception):
            raise result
        return result
    monkeypatch.setattr(client.subprocess, "run", run)
    assert client.main(["SELECT 1"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "SECRET" not in captured.err


def test_success_uses_bounded_no_bytecode_transport(monkeypatch, capsys):
    def run(command, **kwargs):
        assert command[:5] == ["docker", "exec", "--workdir", "/tmp", "airflow-scheduler"]
        assert command[5:8] == ["python", "-B", "-W"]
        assert kwargs["timeout"] == 870
        return SimpleNamespace(returncode=0, stdout='"1"\n', stderr="")
    monkeypatch.setattr(client.subprocess, "run", run)
    assert client.main(["SELECT 1"]) == 0
    assert capsys.readouterr().out == '"1"\n'


def test_fotmob_identity_reads_in_shared_scheduler_with_its_own_password(monkeypatch, capsys):
    def run(command, **kwargs):
        assert command[4:8] == ["--env", "TRINO_MONITOR_IDENTITY=src_fotmob",
                                "--env", "TRINO_MONITOR_PASSWORD_ENV=TRINO_SRC_FOTMOB_PASSWORD"]
        assert command[8] == "airflow-scheduler"
        return SimpleNamespace(returncode=0, stdout='"1"\n', stderr="")

    monkeypatch.setattr(client.subprocess, "run", run)
    assert client.main(["--identity", "src_fotmob", "SELECT 1"]) == 0
    assert capsys.readouterr().out == '"1"\n'
    monkeypatch.setattr(client.subprocess, "run", lambda *a, **k: pytest.fail("transport invoked"))
    assert client.main(["--identity", "src_fotmob", "DELETE FROM iceberg.bronze.fotmob_matches"]) == 2


def test_source_identity_changes_only_the_principal_and_never_the_gate(monkeypatch, capsys):
    def run(command, **kwargs):
        assert command[:4] == ["docker", "exec", "--workdir", "/tmp"]
        assert command[4:8] == ["--env", "TRINO_MONITOR_IDENTITY=src_clubelo",
                                "--env", "TRINO_MONITOR_PASSWORD_ENV=TRINO_SRC_CLUBELO_PASSWORD"]
        assert command[8:] == ["airflow-scheduler", "python", "-B", "-W", "ignore", "-c",
                               client.REMOTE_SCRIPT, "SELECT 1"]
        return SimpleNamespace(returncode=0, stdout='"1"\n', stderr="")

    monkeypatch.setattr(client.subprocess, "run", run)
    assert client.main(["--identity", "src_clubelo", "SELECT 1"]) == 0
    assert capsys.readouterr().out == '"1"\n'
    # An unknown identity, a missing SQL and a write with a known identity all
    # stop before the transport.
    monkeypatch.setattr(client.subprocess, "run", lambda *a, **k: pytest.fail("transport invoked"))
    for argv in (["--identity", "airflow", "SELECT 1"], ["--identity", "src_clubelo"],
                 ["--identity", "src_clubelo", "SELECT 1", "SELECT 2"], ["--identity"]):
        assert client.main(argv) == 2 and capsys.readouterr().out == ""
    assert client.main(["--identity", "src_clubelo", "DELETE FROM iceberg.bronze.t"]) == 2
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("variables, fails", [
    ({"TRINO_MONITOR_IDENTITY": "src_clubelo",
      "TRINO_MONITOR_PASSWORD_ENV": "TRINO_SRC_CLUBELO_PASSWORD",
      "TRINO_SRC_CLUBELO_PASSWORD": "SOURCE"}, False),
    ({"TRINO_MONITOR_IDENTITY": "src_clubelo",
      "TRINO_MONITOR_PASSWORD_ENV": "TRINO_SRC_CLUBELO_PASSWORD",
      "TRINO_SRC_CLUBELO_PASSWORD": "", "TRINO_PASSWORD": "SHARED"}, True),
    ({"TRINO_MONITOR_IDENTITY": "src_clubelo"}, True),
])
def test_remote_source_identity_reads_only_its_named_variable(monkeypatch, capsys, variables, fails):
    seen = {}

    def connect(**kwargs):
        seen.update(kwargs)
        return SimpleNamespace(cursor=lambda: SimpleNamespace(
            execute=lambda sql: None, fetchall=lambda: [("(1,)",)], close=lambda: None),            close=lambda: None)

    monkeypatch.setitem(sys.modules, "trino", SimpleNamespace(
        dbapi=SimpleNamespace(connect=connect),
        auth=SimpleNamespace(BasicAuthentication=lambda user, password: (user, password))))
    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    monkeypatch.delenv("TRINO_MONITOR_IDENTITY", raising=False)
    monkeypatch.delenv("TRINO_MONITOR_PASSWORD_ENV", raising=False)
    monkeypatch.delenv("TRINO_SRC_CLUBELO_PASSWORD", raising=False)
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(sys, "argv", ["-c", "SELECT 1"])
    if fails:
        with pytest.raises(SystemExit) as error:
            exec(client.REMOTE_SCRIPT, {})
        assert error.value.code == 1
        assert seen == {} and "SHARED" not in capsys.readouterr().err
        return
    exec(client.REMOTE_SCRIPT, {})
    assert seen["user"] == "src_clubelo" and seen["auth"] == ("src_clubelo", "SOURCE")
    assert seen["http_scheme"] == "https" and capsys.readouterr().out == '"(1,)"\n'


@pytest.mark.parametrize("rows", [[], RuntimeError("SECRET connection details")])
def test_remote_failure_is_empty_and_redacted(rows, monkeypatch, capsys):
    class Cursor:
        def execute(self, sql):
            pass
        def fetchall(self):
            if isinstance(rows, Exception):
                raise rows
            return rows
        def close(self):
            pass
    connection = SimpleNamespace(cursor=Cursor, close=lambda: None)
    monkeypatch.setitem(sys.modules, "trino", SimpleNamespace(
        dbapi=SimpleNamespace(connect=lambda **kwargs: connection)))
    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    monkeypatch.setattr(sys, "argv", ["-c", "SELECT 1"])
    with pytest.raises(SystemExit) as error:
        exec(client.REMOTE_SCRIPT, {})
    assert error.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "SECRET" not in captured.err


def test_remote_emits_query_metadata_only_when_enabled(monkeypatch, capsys):
    import json

    today_prefix = datetime.now(timezone.utc).strftime("%Y%m%d")

    class Cursor:
        query_id = f"{today_prefix}_060001_00001_abc"
        def execute(self, sql):
            self._sql = sql
        def fetchall(self):
            if "system.runtime.queries" in self._sql:
                return [("2026-11-28T23:59:59.900Z",)]
            return [("ok",)]
        def close(self):
            pass

    connection = SimpleNamespace(cursor=Cursor, close=lambda: None)
    monkeypatch.setitem(sys.modules, "trino", SimpleNamespace(
        dbapi=SimpleNamespace(connect=lambda **kwargs: connection)))
    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    monkeypatch.delenv("TRINO_MONITOR_IDENTITY", raising=False)
    monkeypatch.setattr(sys, "argv", ["-c", "SELECT 1"])

    monkeypatch.delenv("TRINO_MONITOR_EMIT_META", raising=False)
    exec(client.REMOTE_SCRIPT, {})
    captured = capsys.readouterr()
    assert captured.out == '"ok"\n' and captured.err == ""

    monkeypatch.setenv("TRINO_MONITOR_EMIT_META", "1")
    exec(client.REMOTE_SCRIPT, {})
    captured = capsys.readouterr()
    assert captured.out == '"ok"\n'
    meta = json.loads(captured.err.strip())
    assert meta["query_id"] == f"{today_prefix}_060001_00001_abc"
    assert meta["user"] == "airflow"
    assert date.fromisoformat(meta["day_utc"]).isoformat() == meta["day_utc"]

    # Cross-midnight query_id resolves Trino's exact ended UTC date via system.runtime.queries.
    Cursor.query_id = "20261128_235959_00001_abc"
    exec(client.REMOTE_SCRIPT, {})
    captured = capsys.readouterr()
    meta = json.loads(captured.err.strip())
    assert meta["day_utc"] == "2026-11-28"

    # Completed 0-row query still emits metadata before exiting 1.
    class EmptyCursor(Cursor):
        def fetchall(self):
            if "system.runtime.queries" in self._sql:
                return [("2026-11-28T23:59:59.900Z",)]
            return []

    connection = SimpleNamespace(cursor=EmptyCursor, close=lambda: None)
    monkeypatch.setitem(sys.modules, "trino", SimpleNamespace(
        dbapi=SimpleNamespace(connect=lambda **kwargs: connection)))
    with pytest.raises(SystemExit) as exc:
        exec(client.REMOTE_SCRIPT, {})
    assert exc.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err.splitlines()[0])["day_utc"] == "2026-11-28"


def test_receipt_recording_end_to_end_satisfies_fotmob_load_meter_n5(tmp_path, monkeypatch, capsys):
    import json
    from scrapers.fotmob import load_meter as meter

    root_a = tmp_path / "meter_a"
    root_b = tmp_path / "meter_b"
    root_a.mkdir()
    root_b.mkdir()
    # Variant B root (event listener) must be skipped so SQL-only receipts never clash with io_input_tables.
    (root_b / "load_meter_receiver.py").write_text("# variant b\n", encoding="utf-8")
    # Untrusted load_meter.py in root_a must NEVER be executed.
    (root_a / "load_meter.py").write_text("raise AssertionError('must never execute')\n", encoding="utf-8")
    sql = ("SELECT count(*) FROM iceberg.bronze.fotmob_matches_current m "
           "LEFT JOIN iceberg.bronze.fotmob_match_payloads_current p ON p.match_id = m.match_id")
    non_fotmob_sql = "SELECT count(*) FROM iceberg.bronze.fbref_match_events"
    comma_sql = "WITH a AS (SELECT 1 AS x FROM iceberg.bronze.fotmob_matches_current), b AS (SELECT 2 AS y) SELECT * FROM a, b"
    qid = "20261101_060200_00001_xyz"

    def run(command, **kwargs):
        assert "--env" in command and "TRINO_MONITOR_EMIT_META=1" in command
        meta = (
            json.dumps({"query_id": qid, "user": "airflow", "day_utc": "2026-11-01"})
            + "\n{unrelated trailing warning\n"
        )
        return SimpleNamespace(returncode=0, stdout='"42"\n', stderr=meta)

    monkeypatch.setattr(client.subprocess, "run", run)
    monkeypatch.setenv(client.RECEIPT_ROOTS_ENV, f" {root_a} : {root_b} : relative/ignored ")
    monkeypatch.setenv(client.RECEIPT_JOB_ENV, "morning_report")

    assert client.main([sql]) == 0
    assert capsys.readouterr().out == '"42"\n'
    # Duplicate query_id is idempotent; non-FotMob and comma-join SQL write no receipt.
    assert client.main([sql]) == 0 and capsys.readouterr().out == '"42"\n'
    assert client.main([non_fotmob_sql]) == 0 and capsys.readouterr().out == '"42"\n'
    assert client.main([comma_sql]) == 0 and capsys.readouterr().out == '"42"\n'

    assert not (root_b / "maintenance-receipts").exists()
    reg_path = root_a / "maintenance-receipts" / "2026-11-01.json"
    registry = json.loads(reg_path.read_text(encoding="utf-8"))
    assert registry["day_utc"] == "2026-11-01"
    assert len(registry["receipts"]) == 1
    assert registry["receipts"][0]["query_id"] == qid
    assert registry["receipts"][0]["job"] == "morning_report"

    # End-to-end verification: load_meter accepts the written receipt and passes N5!
    tables = ["iceberg.bronze.fotmob_matches_current", "iceberg.bronze.fotmob_match_payloads_current"]
    records = []
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    for minute in range(1440):
        t0 = start.replace(hour=minute // 60, minute=minute % 60)
        t1 = datetime.fromtimestamp(t0.timestamp() + 60, tz=timezone.utc)
        records.append({
            "grain": "heartbeat", "poll_id": f"p{minute}",
            "polled_at": meter.utc_text(t1), "window_start": meter.utc_text(t0),
            "window_end": meter.utc_text(t1), "poll_interval_s": 60,
            "watermark_ok": True, "n5_measurable": True,
            "discovered_tables": tables, "status": "ok", "gap_reason": None,
        })
    records.append({
        "grain": "snapshot", "poll_id": "p362", "query_id": qid,
        "user": "airflow", "source": "trino-python-client", "query": sql,
        "state": "FINISHED", "created": "2026-11-01T06:02:00Z",
        "started": "2026-11-01T06:02:01Z", "ended": "2026-11-01T06:02:05Z",
        "error_code": None, "stmt_type": "read",
    })
    registry = meter._load_maintenance_registry(reg_path)
    _, report = meter.aggregate_day(records, "2026-11-01", snapshot_counts={}, maintenance_registry=registry)
    assert report["pass"] is True
    assert report["blocking_ops_total"] == 0
    assert report["allowed_platform_ops_total"] == 2
    assert report["verdicts"]["N5"]["pass"] is True


def test_receipt_recording_hardening_symlinks_zero_rows_and_errors(tmp_path, monkeypatch, capsys):
    import json

    sql = "SELECT count(*) FROM iceberg.bronze.fotmob_matches_current"
    missing_root = tmp_path / "does_not_exist" / "nested"
    symlink_root = tmp_path / "symlink_root"
    real_dir = tmp_path / "real_dir"
    real_dir.mkdir()
    symlink_root.symlink_to(real_dir)

    def run_empty(command, **kwargs):
        meta = json.dumps({"query_id": "20261101_060200_00002_xyz", "user": "airflow", "day_utc": "2026-11-01"}) + "\n"
        return SimpleNamespace(returncode=1, stdout="", stderr=meta + "trino-monitor: query failed or returned no rows\n")

    monkeypatch.setattr(client.subprocess, "run", run_empty)
    monkeypatch.setenv(client.RECEIPT_ROOTS_ENV, f"{missing_root}:{symlink_root}:{real_dir}")
    monkeypatch.setenv(client.RECEIPT_JOB_ENV, "morning_report")
    # 0-row finished query returns 1, creates NO arbitrary directories, ignores symlink root,
    # and still records receipt in valid real_dir.
    assert client.main([sql]) == 1 and capsys.readouterr().out == ""
    assert not missing_root.parent.exists()
    reg = json.loads((real_dir / "maintenance-receipts" / "2026-11-01.json").read_text(encoding="utf-8"))
    assert len(reg["receipts"]) == 1

    # Symlink at maintenance-receipts/<day>.json is refused cleanly without failing caller.
    sym_dir = tmp_path / "sym_target_dir"
    (sym_dir / "maintenance-receipts").mkdir(parents=True)
    outside = tmp_path / "outside.json"
    outside.write_text("DO_NOT_TOUCH", encoding="utf-8")
    (sym_dir / "maintenance-receipts" / "2026-11-01.json").symlink_to(outside)

    def run_ok(command, **kwargs):
        meta = json.dumps({"query_id": "20261101_060200_00003_xyz", "user": "airflow", "day_utc": "2026-11-01"}) + "\n"
        return SimpleNamespace(returncode=0, stdout='"1"\n', stderr=meta)

    monkeypatch.setattr(client.subprocess, "run", run_ok)
    monkeypatch.setenv(client.RECEIPT_ROOTS_ENV, str(sym_dir))
    assert client.main([sql]) == 0 and capsys.readouterr().out == '"1"\n'
    assert outside.read_text(encoding="utf-8") == "DO_NOT_TOUCH"

    # Invalid job or explicit --identity disables receipt emission before Docker.
    good_root = tmp_path / "meter"
    good_root.mkdir()
    monkeypatch.setenv(client.RECEIPT_ROOTS_ENV, str(good_root))
    monkeypatch.setenv(client.RECEIPT_JOB_ENV, "invalid_job")

    def assert_no_emit(command, **kwargs):
        assert "TRINO_MONITOR_EMIT_META=1" not in command
        return SimpleNamespace(returncode=0, stdout='"1"\n', stderr="")

    monkeypatch.setattr(client.subprocess, "run", assert_no_emit)
    assert client.main([sql]) == 0 and capsys.readouterr().out == '"1"\n'
    monkeypatch.setenv(client.RECEIPT_JOB_ENV, "morning_report")
    assert client.main(["--identity", "src_clubelo", sql]) == 0 and capsys.readouterr().out == '"1"\n'
    assert not (good_root / "maintenance-receipts").exists()


def test_extract_fotmob_read_operations_matches_load_meter_edge_cases():
    from scrapers.fotmob import load_meter as meter

    # Stage tables must be included identically to load_meter.parse_sql so mixed
    # queries never emit partial receipts (receipt_query_mismatch).
    stage_sql = (
        "SELECT count(*) FROM iceberg.bronze.fotmob_matches m "
        "JOIN iceberg.bronze.fotmob_matches__stg_abcdef12 s ON m.match_id = s.match_id"
    )
    assert client._extract_fotmob_read_operations(stage_sql) == (
        ("iceberg.bronze.fotmob_matches", "scan_read"),
        ("iceberg.bronze.fotmob_matches__stg_abcdef12", "scan_read"),
    )
    assert client._extract_fotmob_read_operations(stage_sql) == meter.parse_sql(stage_sql, ()).operations

    # Normal function calls like substr(x, 1, 4) and trim(x) have no expression-level
    # FROM keyword and must still emit receipts matching load_meter.parse_sql.
    for normal_sql in (
        "SELECT substr(source_season_key, 1, 4), trim(CAST(match_id AS varchar)) FROM iceberg.bronze.fotmob_matches_current",
        "SELECT 'FROM' FROM iceberg.bronze.fotmob_matches_current",
    ):
        parsed = meter.parse_sql(normal_sql, ())
        assert parsed.unparsed is False, normal_sql
        assert client._extract_fotmob_read_operations(normal_sql) == (
            ("iceberg.bronze.fotmob_matches_current", "scan_read"),
        )
        assert client._extract_fotmob_read_operations(normal_sql) == parsed.operations

    # Constructs rejected as unparsed by load_meter.parse_sql must return ()
    # so trino_monitor_ro never emits an unobserved_receipt.
    unparsed_queries = [
        "SELECT x FROM iceberg.bronze.fotmob_matches CROSS JOIN UNNEST(ARRAY[1, 2]) AS t(x)",
        "SELECT x FROM iceberg.bronze.fotmob_matches CROSS JOIN LATERAL (SELECT 1 AS x)",
        "WITH t(x) AS (SELECT match_id FROM iceberg.bronze.fotmob_matches) SELECT x FROM t",
        "SELECT EXTRACT(YEAR FROM now()) FROM iceberg.bronze.fotmob_matches",
        "SELECT TRIM(' ' FROM CAST(match_id AS varchar)) FROM iceberg.bronze.fotmob_matches",
        "SELECT SUBSTRING(CAST(match_id AS varchar) FROM 1 FOR 3) FROM iceberg.bronze.fotmob_matches",
        "SELECT match_id IS DISTINCT FROM 0 FROM iceberg.bronze.fotmob_matches",
        "SELECT * FROM iceberg.bronze.fotmob_matches, iceberg.bronze.fotmob_competitions",
        "SELECT * FROM (VALUES 1) AS one(x) LEFT JOIN iceberg.bronze.fotmob_matches ON true",
    ]
    for query in unparsed_queries:
        parsed = meter.parse_sql(query, ())
        assert parsed.unparsed is True, query
        assert client._extract_fotmob_read_operations(query) == (), query


def test_sofascore_identity_routes_to_sofascore_scheduler_and_keeps_gate(monkeypatch, capsys, tmp_path):
    def run(command, **kwargs):
        assert command[:4] == ["docker", "exec", "--workdir", "/tmp"]
        assert command[4:8] == [
            "--env", "TRINO_MONITOR_IDENTITY=src_sofascore",
            "--env", "TRINO_MONITOR_PASSWORD_ENV=TRINO_PASSWORD",
        ]
        assert command[8:] == [
            "sofascore-airflow-scheduler", "python", "-B", "-W", "ignore", "-c",
            client.REMOTE_SCRIPT, "SELECT 1",
        ]
        return SimpleNamespace(returncode=0, stdout='"1"\n', stderr="")

    monkeypatch.setenv("TRINO_MONITOR_RECEIPT_ROOTS", str(tmp_path))
    monkeypatch.setenv("TRINO_MONITOR_RECEIPT_JOB", "morning_report")
    monkeypatch.setattr(client.subprocess, "run", run)
    assert client.main(["--identity", "src_sofascore", "SELECT 1"]) == 0
    assert capsys.readouterr().out == '"1"\n'
    assert not (tmp_path / "maintenance-receipts").exists()

    monkeypatch.setattr(client.subprocess, "run", lambda *a, **k: pytest.fail("transport invoked"))
    assert client.main(["--identity", "src_sofascore", "DELETE FROM iceberg.bronze.sofascore_schedule"]) == 2
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("variables, fails", [
    ({"TRINO_MONITOR_IDENTITY": "src_sofascore",
      "TRINO_MONITOR_PASSWORD_ENV": "TRINO_PASSWORD",
      "TRINO_USER": "src_sofascore",
      "TRINO_PASSWORD": "SS_SECRET"}, False),
    ({"TRINO_MONITOR_IDENTITY": "src_sofascore",
      "TRINO_MONITOR_PASSWORD_ENV": "TRINO_PASSWORD",
      "TRINO_USER": "airflow",
      "TRINO_PASSWORD": "SHARED_SECRET"}, True),
    ({"TRINO_MONITOR_IDENTITY": "src_sofascore",
      "TRINO_MONITOR_PASSWORD_ENV": "TRINO_PASSWORD",
      "TRINO_PASSWORD": "SHARED_SECRET"}, True),
    ({"TRINO_MONITOR_IDENTITY": "src_sofascore",
      "TRINO_MONITOR_PASSWORD_ENV": "TRINO_PASSWORD",
      "TRINO_USER": "src_sofascore",
      "TRINO_PASSWORD": ""}, True),
])
def test_remote_sofascore_identity_requires_matching_trino_user(monkeypatch, capsys, variables, fails):
    seen = {}

    def connect(**kwargs):
        seen.update(kwargs)
        return SimpleNamespace(
            cursor=lambda: SimpleNamespace(
                execute=lambda sql: None, fetchall=lambda: [("ok",)], close=lambda: None
            ),
            close=lambda: None,
        )

    monkeypatch.setitem(sys.modules, "trino", SimpleNamespace(
        dbapi=SimpleNamespace(connect=connect),
        auth=SimpleNamespace(BasicAuthentication=lambda user, password: (user, password)),
    ))
    for key in ("TRINO_USER", "TRINO_PASSWORD", "TRINO_MONITOR_IDENTITY", "TRINO_MONITOR_PASSWORD_ENV"):
        monkeypatch.delenv(key, raising=False)
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(sys, "argv", ["-c", "SELECT 1"])
    if fails:
        with pytest.raises(SystemExit) as error:
            exec(client.REMOTE_SCRIPT, {})
        assert error.value.code == 1
        err = capsys.readouterr().err
        assert seen == {} and "SHARED_SECRET" not in err and "SS_SECRET" not in err
        return
    exec(client.REMOTE_SCRIPT, {})
    assert seen["user"] == "src_sofascore" and seen["auth"] == ("src_sofascore", "SS_SECRET")
    assert seen["http_scheme"] == "https" and capsys.readouterr().out == '"ok"\n'
