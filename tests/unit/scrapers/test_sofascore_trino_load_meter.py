"""Unit tests for SofaScore daily Trino load meter (#2127) and shared receiver hook."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import http.client
import json
from pathlib import Path
import sqlite3
import threading

import pytest

from deploy.sofascore import trino_load_meter as meter
from scrapers.fotmob import load_meter_receiver as receiver_mod


UTC = timezone.utc


def _event(
    *,
    query_id: str = "20261212_000100_00001_abcde",
    user: str = "src_sofascore",
    query: str = "SELECT * FROM iceberg.bronze.sofascore_schedule",
    state: str = "FINISHED",
    inputs: list[dict] | None = None,
    output: dict | list[dict] | None = None,
    end_time: str = "2026-12-12T00:01:05.000Z",
    failure_info: dict | None = None,
    meta_complete: bool = True,
    stats_complete: bool = True,
) -> dict:
    io_meta: dict = {"inputs": [] if inputs is None else inputs}
    if output is not None:
        io_meta["output"] = output
    ev: dict = {
        "metadata": {
            "queryId": query_id,
            "query": query,
            "queryState": state,
            "complete": meta_complete,
        },
        "context": {"user": user, "source": "trino-python-client"},
        "ioMetadata": io_meta,
        "statistics": {"complete": stats_complete},
        "createTime": end_time,
        "executionStartTime": end_time,
        "endTime": end_time,
    }
    if failure_info is not None:
        ev["failureInfo"] = failure_info
    return ev


def _io(schema: str, table: str, catalog: str = "iceberg") -> dict:
    return {"catalogName": catalog, "schema": schema, "table": table}


def test_classify_bronze_and_ops_reads_and_writes():
    ev_read = _event(
        query="SELECT * FROM iceberg.ops.sofascore_capture_manifest WHERE status = 'ok'",
        inputs=[_io("ops", "sofascore_capture_manifest")],
    )
    facts = meter.classify(ev_read, None)
    assert facts == {
        "actor": "source",
        "reads": {"ops.sofascore_capture_manifest": 1},
        "outputs": [],
        "finished": True,
        "uncertain": False,
        "maintenance": False,
        "schema_ddl": False,
    }

    ev_merge = _event(
        query=(
            "MERGE INTO iceberg.bronze.sofascore_events t "
            "USING iceberg.bronze.sofascore_events__stg_a1b2c3d4e5f6 s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET x = s.x"
        ),
        inputs=[
            _io("bronze", "sofascore_events"),
            _io("bronze", "sofascore_events__stg_a1b2c3d4e5f6"),
        ],
        output=_io("bronze", "sofascore_events"),
    )
    facts_merge = meter.classify(ev_merge, None)
    assert facts_merge["actor"] == "source"
    assert dict(facts_merge["reads"]) == {"bronze.sofascore_events": 1}
    assert facts_merge["outputs"] == ["bronze.sofascore_events"]
    assert facts_merge["uncertain"] is False


def test_classify_ignores_staging_metadata_and_idempotent_ddl():
    # Caller-provided staging_id (non-hex) CTAS WHERE false
    ctas = _event(
        query=(
            "CREATE TABLE iceberg.bronze.sofascore_events__stg_run_42_map_1 "
            "AS SELECT *, CAST(NULL AS VARCHAR) AS \"__dpf_replace_op\" "
            "FROM iceberg.bronze.sofascore_events WHERE false"
        ),
        output=_io("bronze", "sofascore_events__stg_run_42_map_1"),
    )
    assert meter.classify(ctas, None) is None

    # Staging DROP and INSERT
    drop_stg = _event(
        query="DROP TABLE IF EXISTS iceberg.ops.sofascore_capture_manifest__stg_deadbeef1234",
        output=_io("ops", "sofascore_capture_manifest__stg_deadbeef1234"),
    )
    assert meter.classify(drop_stg, None) is None

    # Schema DDL & SHOW & DESCRIBE & information_schema & probe
    for sql in (
        "CREATE SCHEMA IF NOT EXISTS iceberg.ops",
        "CREATE SCHEMA IF NOT EXISTS iceberg.bronze",
        "SHOW TABLES FROM iceberg.bronze LIKE 'sofascore_events'",
        "DESCRIBE iceberg.bronze.sofascore_events",
        "SELECT table_name FROM iceberg.information_schema.tables WHERE table_schema = 'bronze' AND table_name IN ('sofascore_lineups')",
        "SELECT 1",
        "SELECT current_user",
    ):
        assert meter.classify(_event(query=sql), None) is None

    # Idempotent CREATE TABLE IF NOT EXISTS with zero physical I/O (existing manifest table)
    manifest_ddl = _event(
        query=(
            "CREATE TABLE IF NOT EXISTS iceberg.ops.sofascore_capture_manifest ("
            "source_tournament_id varchar, status varchar) "
            "WITH (format = 'PARQUET', partitioning = ARRAY['source_tournament_id'])"
        ),
    )
    assert meter.classify(manifest_ddl, None) is None

    # Idempotent ALTER TABLE ADD COLUMN IF NOT EXISTS with zero physical I/O
    add_col = _event(
        query='ALTER TABLE iceberg.bronze.sofascore_events ADD COLUMN IF NOT EXISTS "extra_col" varchar',
    )
    assert meter.classify(add_col, None) is None


def test_classify_create_table_as_select_not_ignored_as_schema_ddl():
    ctas_real = _event(
        query="CREATE TABLE IF NOT EXISTS iceberg.bronze.sofascore_events AS SELECT * FROM iceberg.bronze.sofascore_schedule",
        inputs=[_io("bronze", "sofascore_schedule")],
        output=_io("bronze", "sofascore_events"),
    )
    facts = meter.classify(ctas_real, None)
    assert facts is not None
    assert facts["schema_ddl"] is False
    assert facts["outputs"] == ["bronze.sofascore_events"]


def test_classify_airflow_maintenance_vs_violation():
    maint = _event(
        user="airflow",
        query="ALTER TABLE iceberg.bronze.sofascore_schedule EXECUTE optimize(file_size_threshold => '128MB') WHERE league = 'SS-7'",
        output=_io("bronze", "sofascore_schedule"),
    )
    facts_maint = meter.classify(maint, None)
    assert facts_maint["actor"] == "airflow"
    assert facts_maint["maintenance"] is True
    assert meter.event_violations(facts_maint) == set()

    bad_write = _event(
        user="airflow",
        query="INSERT INTO iceberg.ops.sofascore_capture_manifest VALUES ('1')",
        output=_io("ops", "sofascore_capture_manifest"),
    )
    facts_bad = meter.classify(bad_write, None)
    assert facts_bad["maintenance"] is False
    assert meter.event_violations(facts_bad) == {"airflow_table_use"}


def test_classify_ignores_non_sofascore_and_migration_archive():
    other = _event(
        user="src_fotmob",
        query="SELECT * FROM iceberg.bronze.fotmob_matches",
        inputs=[_io("bronze", "fotmob_matches")],
    )
    assert meter.classify(other, None) is None

    archive = _event(
        user="src_sofascore",
        query="SELECT * FROM iceberg.bronze_migration_archive.sofascore_schedule_issue1366_5c95776233d4cd40",
        inputs=[_io("bronze_migration_archive", "sofascore_schedule_issue1366_5c95776233d4cd40")],
    )
    facts = meter.classify(archive, None)
    # Archive is outside tracked bronze/ops, so under src_sofascore with input_data=True it is flagged uncertain (fail-closed)
    assert facts is not None
    assert facts["uncertain"] is True


def test_sink_capture_heartbeat_aggregate_and_render_pass(tmp_path, monkeypatch):
    day = date(2026, 12, 12)
    base_now = datetime(2026, 12, 13, 2, 50, 0, tzinfo=UTC)
    monkeypatch.setattr(meter, "now_utc", lambda: base_now)

    root = tmp_path / "sofascore_meter"
    sink = meter.Sink(root)
    sink.started = datetime(2026, 12, 11, 23, 0, 0, tzinfo=UTC)

    q_read = "20261212_010000_00001_r1"
    q_write = "20261212_010000_00002_w1"
    sink.capture(
        _event(
            query_id=q_read,
            query="SELECT * FROM iceberg.ops.sofascore_capture_manifest",
            inputs=[_io("ops", "sofascore_capture_manifest")],
            end_time="2026-12-12T01:00:05Z",
        ),
        "2026-12-12T01:00:05.500Z",
    )
    sink.capture(
        _event(
            query_id=q_write,
            query="INSERT INTO iceberg.bronze.sofascore_events VALUES (1)",
            output=_io("bronze", "sofascore_events"),
            end_time="2026-12-12T01:00:06Z",
        ),
        "2026-12-12T01:00:06.200Z",
    )

    # Fill all 1440 minutes of 2026-12-12 as ok
    start_ts = meter.midnight(day)
    with meter.database(root) as db:
        db.executemany(
            "INSERT INTO minutes VALUES (?, 1)",
            ((start_ts + 60 * i,) for i in range(1440)),
        )

    # Stub discovery and snapshots (Trino client subprocess)
    def fake_rows(_client, sql):
        if "information_schema.tables" in sql:
            return [
                ["bronze", "sofascore_events"],
                ["ops", "sofascore_capture_manifest"],
            ]
        return [
            [
                "bronze.sofascore_events",
                "append",
                "trino",
                "src_sofascore",
                q_write,
                "",
                "",
                "10001",
                "",
                "2026-12-12T01:00:06Z",
            ],
            [""] * 10,
        ]

    monkeypatch.setattr(meter, "rows", fake_rows)
    report = meter.aggregate(root, day, Path("/fake/trino-ro.sh"))
    assert report["verdict"] == "PASS"
    assert report["violations"] == []
    assert report["incomplete"] == []
    assert report["tables"]["ops.sofascore_capture_manifest"]["input_records_total"] == 1
    assert report["tables"]["bronze.sofascore_events"]["snapshots"] == 1

    rendered = meter.render(root)
    assert rendered == "• Trino sofascore 2026-12-12 PASS scans=1 snapshots=1 minutes=1440"


def test_summarize_flags_scan_and_snapshot_limit_violations(tmp_path, monkeypatch):
    day = date(2026, 12, 12)
    base_now = datetime(2026, 12, 13, 2, 50, 0, tzinfo=UTC)
    monkeypatch.setattr(meter, "now_utc", lambda: base_now)

    root = tmp_path / "sofascore_meter_viol"
    sink = meter.Sink(root)
    sink.capture(
        _event(
            query_id="20261212_010000_00001_big",
            query="SELECT * FROM iceberg.ops.sofascore_capture_manifest",
            inputs=[_io("ops", "sofascore_capture_manifest")] * (meter.LIMIT + 1),
            end_time="2026-12-12T01:00:05Z",
        ),
        "2026-12-12T01:00:05.500Z",
    )
    start_ts = meter.midnight(day)
    with meter.database(root) as db:
        db.executemany(
            "INSERT INTO minutes VALUES (?, 1)",
            ((start_ts + 60 * i,) for i in range(1440)),
        )

    def fake_rows(_client, sql):
        if "information_schema.tables" in sql:
            return [["ops", "sofascore_capture_manifest"]]
        return [[""] * 10]

    monkeypatch.setattr(meter, "rows", fake_rows)
    report = meter.aggregate(root, day, Path("/fake/trino-ro.sh"))
    assert report["verdict"] == "VIOLATION"
    assert "input_record_limit" in report["violations"]


def test_receipt_rejects_wrong_path_and_non_local():
    for bad_url in (
        "http://127.0.0.1:18084/clubelo-healthz",
        "https://127.0.0.1:18084/sofascore-healthz",
        "http://127.0.0.1:18084/sofascore-healthz?x=1",
        "http://192.0.2.1:18084/sofascore-healthz",
    ):
        with pytest.raises(ValueError):
            meter.receipt(bad_url)


def test_receiver_coexistence_and_fault_isolation(tmp_path):
    fotmob_root = tmp_path / "fotmob"
    clubelo_root = tmp_path / "clubelo"
    sofascore_root = tmp_path / "sofascore"

    rec = receiver_mod.EventReceiver(
        fotmob_root,
        clubelo_root=clubelo_root,
        sofascore_root=sofascore_root,
    )
    assert rec.clubelo_enabled is True
    assert rec.sofascore_enabled is True
    assert rec._clubelo is not None
    assert rec._sofascore is not None

    now_iso = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    # 1. SofaScore event captured by SofaScore sink, filtered by FotMob, ignored by ClubElo
    ss_body = json.dumps(
        _event(
            query_id="20261213_022500_00001_ss",
            user="src_sofascore",
            query="SELECT * FROM iceberg.ops.sofascore_capture_manifest",
            inputs=[_io("ops", "sofascore_capture_manifest")],
            end_time=now_iso,
        )
    ).encode("utf-8")
    outcome, code = rec.post(ss_body)
    assert (outcome, code) == ("filtered", 201)

    with meter.database(sofascore_root) as db:
        rows = db.execute("SELECT id, facts FROM events").fetchall()
    assert len(rows) == 1
    assert json.loads(rows[0][1])["reads"] == {"ops.sofascore_capture_manifest": 1}

    with sqlite3.connect(clubelo_root / "clubelo.sqlite3") as cdb:
        assert cdb.execute("SELECT count(*) FROM events").fetchone()[0] == 0

    # 2. Fault in SofaScore sink never breaks FotMob or ClubElo!
    class BrokenSink:
        def capture(self, event, received_at):
            raise RuntimeError("boom")

        def gap(self, received_at):
            raise RuntimeError("gap boom")

        def disable(self):
            self.disabled = True

        def health(self):
            return {"enabled": True, "ready": False, "event_minutes": []}

    broken = BrokenSink()
    rec._sofascore = broken
    ce_body = json.dumps(
        _event(
            query_id="20261213_022500_00002_ce",
            user="src_clubelo",
            query="SELECT * FROM iceberg.bronze.clubelo_ratings",
            inputs=[_io("bronze", "clubelo_ratings")],
            end_time=now_iso,
        )
    ).encode("utf-8")
    outcome2, code2 = rec.post(ce_body)
    assert (outcome2, code2) == ("filtered", 201)
    assert getattr(broken, "disabled", False) is True

    with sqlite3.connect(clubelo_root / "clubelo.sqlite3") as cdb:
        assert cdb.execute("SELECT count(*) FROM events").fetchone()[0] == 1


def test_receiver_http_sofascore_healthz_endpoint(tmp_path):
    rec = receiver_mod.EventReceiver(tmp_path / "fm", sofascore_root=tmp_path / "ss")
    handler = type("TestHandler", (receiver_mod._PostHandler,), {"receiver": rec})
    server = receiver_mod.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
        conn.request("GET", "/sofascore-healthz")
        resp = conn.getresponse()
        body = json.loads(resp.read())
        assert resp.status == 200
        assert body["enabled"] is True
        assert body["ready"] is True
        assert "store" in body
        conn.close()

        # ClubElo endpoint stays 404 when not enabled
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
        conn.request("GET", "/clubelo-healthz")
        assert conn.getresponse().status == 404
        conn.close()
    finally:
        server.shutdown()
        server.server_close()


def test_classify_ignores_sofascore_column_names_aliases_and_gold_ctes():
    # 1. Column named sofascore_season_id in MERGE and staging INSERT must NOT poison hints
    merge_with_col = _event(
        query=(
            'MERGE INTO iceberg.bronze.sofascore_schedule t '
            'USING iceberg.bronze.sofascore_schedule__stg_a1b2c3d4e5f6 s ON t.game_id = s.game_id '
            'WHEN MATCHED THEN UPDATE SET "sofascore_season_id" = s."sofascore_season_id"'
        ),
        inputs=[
            _io("bronze", "sofascore_schedule"),
            _io("bronze", "sofascore_schedule__stg_a1b2c3d4e5f6"),
        ],
        output=_io("bronze", "sofascore_schedule"),
    )
    facts = meter.classify(merge_with_col, None)
    assert facts["uncertain"] is False
    assert dict(facts["reads"]) == {"bronze.sofascore_schedule": 1}
    assert facts["outputs"] == ["bronze.sofascore_schedule"]

    stg_insert = _event(
        query=(
            'INSERT INTO iceberg.bronze.sofascore_schedule__stg_a1b2c3d4e5f6 '
            '("game_id", "sofascore_season_id") VALUES (1, 97532)'
        ),
        output=_io("bronze", "sofascore_schedule__stg_a1b2c3d4e5f6"),
    )
    assert meter.classify(stg_insert, None) is None

    # 2. Silver aliases (AS sofascore_player_id, AS sofascore_match_id) must NOT poison hints
    silver_sql = _event(
        user="src_sofascore",
        query=(
            "CREATE TABLE iceberg.silver.sofascore_player_ratings AS "
            "SELECT sp.player_id AS sofascore_player_id, sp.match_id AS sofascore_match_id "
            "FROM iceberg.bronze.sofascore_player_ratings sp"
        ),
        inputs=[_io("bronze", "sofascore_player_ratings")],
        output=_io("silver", "sofascore_player_ratings"),
    )
    silver_facts = meter.classify(silver_sql, None)
    assert silver_facts["uncertain"] is False
    assert dict(silver_facts["reads"]) == {"bronze.sofascore_player_ratings": 1}
    assert silver_facts["outputs"] == []

    # 3. Gold CTEs (sofascore_latest, sofascore_final) over Silver tables under airflow -> ignored
    gold_sql = _event(
        user="airflow",
        query=(
            "WITH base AS (SELECT 1 AS id), "
            "sofascore_latest AS (SELECT id FROM iceberg.silver.sofascore_player_profile), "
            "sofascore_final AS (SELECT * FROM sofascore_latest) "
            "SELECT * FROM base LEFT JOIN sofascore_final ON base.id = sofascore_final.id"
        ),
        inputs=[_io("silver", "sofascore_player_profile")],
        output=_io("gold", "dim_player"),
    )
    assert meter.classify(gold_sql, None) is None

    # 4. Real unqualified table reference (not a CTE) IS still caught fail-closed
    unqual_read = _event(
        user="src_sofascore",
        query="SELECT * FROM sofascore_capture_manifest",
        inputs=[],  # missing physical I/O -> must flag uncertain!
    )
    unqual_facts = meter.classify(unqual_read, None)
    assert unqual_facts is not None
    assert unqual_facts["uncertain"] is True


def test_classify_airflow_manifest_optimize_without_parens_is_maintenance():
    maint_no_parens = _event(
        user="airflow",
        query='ALTER TABLE iceberg."ops"."sofascore_capture_manifest" EXECUTE optimize',
        output=_io("ops", "sofascore_capture_manifest"),
    )
    facts = meter.classify(maint_no_parens, None)
    assert facts["actor"] == "airflow"
    assert facts["maintenance"] is True
    assert meter.event_violations(facts) == set()


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE IF NOT EXISTS iceberg.bronze.sofascore_events (a) AS (SELECT 1)",
        "CREATE TABLE IF NOT EXISTS iceberg.bronze.sofascore_events (a) AS WITH cte AS (SELECT 1) SELECT * FROM (SELECT 1)",
        "CREATE TABLE IF NOT EXISTS iceberg.bronze.sofascore_events (a) WITH (format = 'PARQUET') AS SELECT * FROM (SELECT 1)",
        "CREATE TABLE IF NOT EXISTS iceberg.bronze.sofascore_events (a) WITH (format = 'PARQUET') AS (SELECT * FROM iceberg.bronze.sofascore_schedule)",
        "CREATE TABLE IF NOT EXISTS iceberg.bronze.sofascore_events (a int) WITH (format = 'PARQUET') AS VALUES (1)",
    ],
)
def test_create_table_if_not_exists_rejects_ctas_bypasses(sql):
    # With physical output: must NOT mark schema_ddl=True
    ev_out = _event(query=sql, output=_io("bronze", "sofascore_events"))
    facts_out = meter.classify(ev_out, None)
    assert facts_out is not None
    assert facts_out["schema_ddl"] is False
    assert facts_out["outputs"] == ["bronze.sofascore_events"]

    # With zero physical I/O: must NOT silently return None; must flag uncertain
    ev_empty = _event(query=sql, inputs=[], output=None)
    facts_empty = meter.classify(ev_empty, None)
    assert facts_empty is not None
    assert facts_empty["uncertain"] is True


def test_receiver_releases_clubelo_pending_before_sofascore_capture(tmp_path):
    rec = receiver_mod.EventReceiver(
        tmp_path / "fotmob",
        clubelo_root=tmp_path / "clubelo",
        sofascore_root=tmp_path / "sofascore",
    )
    observed = {}

    class SpySofaScoreSink:
        def capture(self, event, received_at):
            observed["clubelo_pending_during_sofascore"] = dict(rec._clubelo_pending)
            observed["sofascore_pending_during_sofascore"] = dict(rec._sofascore_pending)

        def gap(self, received_at):
            pass

        def disable(self):
            pass

        def health(self):
            return {"enabled": True, "ready": True, "event_minutes": []}

    rec._sofascore = SpySofaScoreSink()
    now_iso = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    body = json.dumps(
        _event(
            query_id="20261213_023500_00001_iso",
            user="src_clubelo",
            query="SELECT * FROM iceberg.bronze.clubelo_ratings",
            inputs=[_io("bronze", "clubelo_ratings")],
            end_time=now_iso,
        )
    ).encode("utf-8")
    outcome, code = rec.post(body)
    assert (outcome, code) == ("filtered", 201)
    assert observed["clubelo_pending_during_sofascore"] == {}
    assert sum(observed["sofascore_pending_during_sofascore"].values()) == 1
    assert rec._clubelo_pending == {}
    assert rec._sofascore_pending == {}


def test_classify_live_dq_replace_scalar_function_not_treated_as_write():
    dq_sql = (
        "WITH rejected_matches AS ("
        "SELECT DISTINCT json_extract_scalar(replace(r.row_json, ': NaN,', ': null,'), '$.match_id') AS match_id "
        "FROM iceberg.bronze.sofascore_rejected_rows r) "
        "SELECT COUNT(*) FROM iceberg.bronze.sofascore_schedule s "
        "LEFT JOIN iceberg.ops.sofascore_capture_manifest m ON m.target_id = CAST(s.game_id AS varchar) "
        "WHERE EXISTS (SELECT 1 FROM rejected_matches r WHERE r.match_id = CAST(s.game_id AS varchar))"
    )
    ev = _event(
        query=dq_sql,
        inputs=[
            _io("bronze", "sofascore_rejected_rows"),
            _io("bronze", "sofascore_schedule"),
            _io("ops", "sofascore_capture_manifest"),
        ],
    )
    facts = meter.classify(ev, None)
    assert facts is not None
    assert facts["uncertain"] is False
    assert dict(facts["reads"]) == {
        "bronze.sofascore_rejected_rows": 1,
        "bronze.sofascore_schedule": 1,
        "ops.sofascore_capture_manifest": 1,
    }


def test_classify_execute_immediate_probe_and_shared_ops_proxy_traffic_runs():
    assert meter.classify(_event(query="EXECUTE IMMEDIATE 'SELECT 1'"), None) is None
    # Non-probe EXECUTE IMMEDIATE stays fail-closed (uncertain)
    bad_exec = meter.classify(_event(query="EXECUTE IMMEDIATE 'DELETE FROM iceberg.bronze.sofascore_events'"), None)
    assert bad_exec is not None and bad_exec["uncertain"] is True

    # Shared ops.proxy_traffic_runs telemetry (DDL + INSERT) under src_sofascore -> ignored
    for ev in (
        _event(
            query="CREATE TABLE IF NOT EXISTS iceberg.ops.proxy_traffic_runs (run_ts timestamp(6), total_mb double) WITH (format = 'PARQUET')"
        ),
        _event(
            query="ALTER TABLE iceberg.ops.proxy_traffic_runs ADD COLUMN IF NOT EXISTS wire_mb double"
        ),
        _event(
            query="INSERT INTO iceberg.ops.proxy_traffic_runs (source, total_mb) VALUES ('sofascore', 1.2)",
            output=_io("ops", "proxy_traffic_runs"),
        ),
    ):
        assert meter.classify(ev, None) is None

    # Query reading a SofaScore table AND writing proxy_traffic_runs IS still counted!
    mixed = _event(
        query="INSERT INTO iceberg.ops.proxy_traffic_runs SELECT count(*) FROM iceberg.bronze.sofascore_schedule",
        inputs=[_io("bronze", "sofascore_schedule")],
        output=_io("ops", "proxy_traffic_runs"),
    )
    facts_mixed = meter.classify(mixed, None)
    assert facts_mixed is not None
    assert dict(facts_mixed["reads"]) == {"bronze.sofascore_schedule": 1}


def test_classify_user_canceled_readonly_counts_scan_without_uncertain():
    ev_canceled_read = _event(
        state="FAILED",
        query="SELECT COUNT(*) FROM iceberg.bronze.sofascore_schedule WHERE league = 'SS-52' AND season = '2627'",
        inputs=[_io("bronze", "sofascore_schedule")],
        failure_info={"errorCode": {"code": 65536, "name": "USER_CANCELED", "type": "USER_ERROR"}},
    )
    facts = meter.classify(ev_canceled_read, None)
    assert facts is not None
    assert facts["finished"] is False
    assert facts["uncertain"] is False
    assert dict(facts["reads"]) == {"bronze.sofascore_schedule": 1}

    # Non-USER_CANCELED failure stays uncertain (fail-closed)
    ev_other_err = _event(
        state="FAILED",
        query="SELECT COUNT(*) FROM iceberg.bronze.sofascore_schedule",
        inputs=[_io("bronze", "sofascore_schedule")],
        failure_info={"errorCode": {"code": 1, "name": "GENERIC_INTERNAL_ERROR", "type": "INTERNAL_ERROR"}},
    )
    assert meter.classify(ev_other_err, None)["uncertain"] is True

    # USER_CANCELED on a write statement stays uncertain (fail-closed)
    ev_canceled_write = _event(
        state="FAILED",
        query="INSERT INTO iceberg.bronze.sofascore_events SELECT * FROM iceberg.bronze.sofascore_schedule",
        inputs=[_io("bronze", "sofascore_schedule")],
        output=_io("bronze", "sofascore_events"),
        failure_info={"errorCode": {"code": 65536, "name": "USER_CANCELED", "type": "USER_ERROR"}},
    )
    assert meter.classify(ev_canceled_write, None)["uncertain"] is True


def test_classify_iceberg_metadata_partition_delete_without_inputs():
    # Iceberg partition-level metadata DELETE commits output without scanning data files
    ev_del = _event(
        query="DELETE FROM iceberg.bronze.sofascore_rounds WHERE (league = 'SS-171' AND season = '2627')",
        inputs=[],
        output=_io("bronze", "sofascore_rounds"),
    )
    facts = meter.classify(ev_del, None)
    assert facts is not None
    assert facts["uncertain"] is False
    assert facts["outputs"] == ["bronze.sofascore_rounds"]
    assert dict(facts["reads"]) == {}

    # DELETE with a subquery reading another table STILL requires that read in inputs
    ev_del_sub = _event(
        query="DELETE FROM iceberg.bronze.sofascore_rounds WHERE round_id IN (SELECT round_id FROM iceberg.bronze.sofascore_schedule)",
        inputs=[],
        output=_io("bronze", "sofascore_rounds"),
    )
    assert meter.classify(ev_del_sub, None)["uncertain"] is True

    # DELETE missing output stays uncertain (fail-closed)
    ev_del_no_out = _event(
        query="DELETE FROM iceberg.bronze.sofascore_rounds WHERE league = 'SS-171'",
        inputs=[],
        output=None,
    )
    assert meter.classify(ev_del_no_out, None)["uncertain"] is True


def test_initialize_enables_wal_and_busy_timeout(tmp_path):
    root = tmp_path / "wal"
    meter.initialize(root)
    with meter.database(root, timeout=meter.RECEIVE_DB_TIMEOUT) as db:
        mode = db.execute("PRAGMA journal_mode").fetchone()[0]
        busy = db.execute("PRAGMA busy_timeout").fetchone()[0]
    assert mode.lower() == "wal"
    assert busy == 5000
    assert meter.RECEIVE_DB_TIMEOUT >= 5.0


def test_concurrent_sink_capture_threads_do_not_drop_events(tmp_path):
    root = tmp_path / "concurrent"
    sink = meter.Sink(root)
    now = meter.now_utc()
    now_iso = now.isoformat()
    errors = []

    def worker(tid):
        try:
            for i in range(8):
                ev = _event(
                    query_id=f"20261215_171200_{tid:02d}{i:02d}_ss",
                    end_time=now_iso,
                )
                sink.capture(ev, now_iso)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(tid,)) for tid in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    assert list(meter.loss_markers(root)) == []
    with meter.database(root) as db:
        count = db.execute("SELECT count(*) FROM events").fetchone()[0]
    assert count == 64


def test_heartbeat_fetches_receipt_before_opening_database(tmp_path, monkeypatch):
    root = tmp_path / "hb"
    token = meter.initialize(root)
    now = meter.now_utc().replace(second=10, microsecond=0)
    stop = now.replace(second=0, microsecond=0)
    start = stop - meter.MINUTE
    order = []

    def fake_receipt(url):
        order.append("receipt")
        return {
            "enabled": True,
            "ready": True,
            "store": token,
            "started": (start - meter.MINUTE).isoformat(),
            "checked": now.isoformat(),
            "uptime": 120.0,
            "event_minutes": [int(start.timestamp())],
        }

    orig_database = meter.database

    def tracked_database(*args, **kwargs):
        order.append("database")
        return orig_database(*args, **kwargs)

    monkeypatch.setattr(meter, "receipt", fake_receipt)
    monkeypatch.setattr(meter, "database", tracked_database)
    monkeypatch.setattr(meter, "now_utc", lambda: now)

    meter.heartbeat(root, stop, "ok", "http://127.0.0.1:18084/sofascore-healthz")

    assert order == ["receipt", "database"]
    with orig_database(root) as db:
        row = db.execute("SELECT ok FROM minutes WHERE start = ?", (int(start.timestamp()),)).fetchone()
    assert row == (1,)
