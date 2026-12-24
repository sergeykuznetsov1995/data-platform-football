"""Wave 2A regression tests for FBref Bronze runtime, storage, and resource safety."""

from __future__ import annotations

import gzip
import hashlib
import importlib.util
import json
import logging
import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from scrapers.fbref import raw_audit, raw_store, readiness
from scrapers.fbref.fetcher import FBrefFetcher
from scrapers.fbref.match_parser import DatasetParseResult, DatasetStatus
from scrapers.fbref.proxy_lease import FBrefProxyLeaseClient
from scrapers.fbref.raw_audit import RawAuditError
from scrapers.fbref.raw_store import (
    PageTarget,
    RawPageCorrupt,
    RawPageStore,
    match_page_target,
)
from scrapers.fbref.readiness import ReadinessError, check_raw_store_read_access
from scrapers.fbref.typed_bronze import FBrefTypedBronzeWriter


pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]


def _load_script(name: str, relative: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_raw_store_caps_decompression_and_preserves_hash_mismatch(tmp_path, monkeypatch):
    store = RawPageStore.from_uri(tmp_path.as_uri())
    target = match_page_target("a071faa8")
    record = store.store_response(
        target,
        b"<html><body>ok</body></html>",
        logical_refresh_id="refresh-1",
        http_status=200,
    )

    # Small tampered blob still hits the canonical Content hash mismatch check.
    tampered_gz = gzip.compress(b"<html><body>tampered-longer</body></html>", mtime=0)
    manifest_key = store.fetch_manifest_key("refresh-1")
    manifest = store.read_manifest(manifest_key)
    store._write_bytes(record.blob_key, tampered_gz)
    manifest["encoded_bytes"] = len(tampered_gz)
    manifest["response_encoded_bytes"] = len(tampered_gz)
    store._write_json(manifest_key, manifest)
    with pytest.raises(RawPageCorrupt, match="Content hash mismatch"):
        store.load_fetch("refresh-1")

    # Oversized gzip payload is rejected before unbounded decompression.
    monkeypatch.setattr(raw_store, "MAX_RAW_DECODED_BYTES", 1024)
    bomb_gz = gzip.compress(b"\x00" * 4096, mtime=0)
    store._write_bytes(record.blob_key, bomb_gz)
    manifest["encoded_bytes"] = len(bomb_gz)
    manifest["response_encoded_bytes"] = len(bomb_gz)
    manifest["decoded_bytes"] = 32
    store._write_json(manifest_key, manifest)
    with pytest.raises(RawPageCorrupt, match="exceeds 1024 bytes"):
        store.load_fetch("refresh-1")

    # Negative decoded_bytes in manifest is rejected immediately.
    manifest["decoded_bytes"] = -1
    store._write_json(manifest_key, manifest)
    with pytest.raises(RawPageCorrupt, match="Invalid blob byte bounds"):
        store.load_fetch("refresh-1")


def test_raw_store_and_audit_reject_path_traversal_while_allowing_root_probe(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    outside = tmp_path / "outside.json"
    outside.write_text('{"secret": true}\n', encoding="utf-8")

    store = RawPageStore.from_uri(raw_dir.as_uri())
    assert check_raw_store_read_access(store)["status"] == "passed"

    for unsafe in ("/etc/hosts", "../outside.json", "blobs/../../outside.json", "a//b", "a\\b", "a\x00b", "blobs/"):
        with pytest.raises(RawPageCorrupt, match="Unsafe raw relative path"):
            store._path(unsafe)

    crafted_target = PageTarget(
        source="fbref",
        page_kind="match",
        target_id="fbref:match:../escape",
        canonical_url="https://fbref.com/en/matches/a071faa8",
        source_ids={"match_id": "../escape"},
    )
    key = RawPageStore._target_manifest_key(crafted_target)
    assert ".." not in key
    assert key.startswith("targets/match/")

    conn = sqlite3.connect(":memory:")
    try:
        bad_key = "../outside.json"
        digest = "a" * 64
        row_hash = hashlib.sha256(
            json.dumps([[bad_key, 10, 1, "tok", digest]], separators=(",", ":")).encode("ascii")
        ).hexdigest()
        baseline = {
            "schema_version": raw_audit.RAW_INVENTORY_SCHEMA_VERSION,
            "raw_root_sha256": raw_audit._raw_store_identity_sha256(store),
            "object_count": 1,
            "encoded_bytes": 10,
            "fingerprint_sha256": row_hash,
            "objects": [
                {
                    "key": bad_key,
                    "encoded_bytes": 10,
                    "mtime_ns": 1,
                    "version_token": "tok",
                    "sha256": digest,
                }
            ],
        }
        with pytest.raises(RawAuditError, match="invalid object"):
            raw_audit._load_validated_baseline(
                conn,
                baseline,
                expected_root_sha256=baseline["raw_root_sha256"],
            )
    finally:
        conn.close()


def test_readiness_bounded_probe_reaps_grandchild_holding_stdout_pipe(tmp_path, monkeypatch):
    install_dir = tmp_path / "camoufox"
    font_dir = install_dir / "fontconfig" / "windows"
    font_dir.mkdir(parents=True)
    (font_dir / "fonts.conf").write_text("<fontconfig/>", encoding="utf-8")
    (install_dir / "version.json").write_text(
        json.dumps(
            {
                "version": readiness.CAMOUFOX_BROWSER_VERSION,
                "release": readiness.CAMOUFOX_BROWSER_RELEASE,
            }
        ),
        encoding="utf-8",
    )
    pid_file = tmp_path / "grandchild.pid"
    exe = install_dir / "camoufox-bin"
    exe.write_text(
        f"#!/bin/sh\n(sleep 60 & echo $! > '{pid_file}'; wait)\n",
        encoding="utf-8",
    )
    exe.chmod(0o755)
    monkeypatch.setattr(readiness, "_CAMOUFOX_PROBE_TIMEOUT_SECONDS", 0.25)

    with pytest.raises(ReadinessError, match="TimeoutExpired"):
        readiness.validate_camoufox_runtime(
            package_version=readiness.CAMOUFOX_PACKAGE_VERSION,
            playwright_version=readiness.PLAYWRIGHT_PACKAGE_VERSION,
            curl_cffi_version=readiness.CURL_CFFI_PACKAGE_VERSION,
            install_dir=install_dir,
        )

    if pid_file.exists():
        grandchild_pid = int(pid_file.read_text(encoding="utf-8").strip())
        with pytest.raises(ProcessLookupError):
            os.kill(grandchild_pid, 0)


def test_meter_and_lease_client_close_owned_http_sessions_only(monkeypatch):
    created_sessions = []

    class _FakeResponse:
        def __init__(self, status_code: int, payload: dict):
            self.status_code = status_code
            self._payload = payload
            self.closed = False

        def json(self):
            return self._payload

        def close(self):
            self.closed = True

    class _FakeSession:
        def __init__(self, response: _FakeResponse):
            self._response = response
            self.trust_env = True
            self.closed = False
            created_sessions.append(self)

        def get(self, *_args, **_kwargs):
            return self._response

        def request(self, *_args, **_kwargs):
            return self._response

        def close(self):
            self.closed = True

    import requests

    bad_resp = _FakeResponse(401, {"error": "unauthorized"})
    monkeypatch.setattr(requests, "Session", lambda: _FakeSession(bad_resp))
    with pytest.raises(ReadinessError, match="HTTP 401"):
        readiness.validate_fbref_proxy_meter(
            "http://fbref_proxy_filter:8900",
            control_token="t" * 32,
            required_bytes=1024,
            minimum_configured_exits=1,
        )
    assert bad_resp.closed is True
    assert created_sessions[-1].closed is True

    # Injected caller session is NOT closed by validate_fbref_proxy_meter.
    injected = _FakeSession(_FakeResponse(401, {"error": "unauthorized"}))
    with pytest.raises(ReadinessError):
        readiness.validate_fbref_proxy_meter(
            "http://fbref_proxy_filter:8900",
            control_token="t" * 32,
            required_bytes=1024,
            minimum_configured_exits=1,
            session=injected,
        )
    assert injected.closed is False

    lease_resp = _FakeResponse(500, {"error": "boom"})
    monkeypatch.setattr(requests, "Session", lambda: _FakeSession(lease_resp))
    with FBrefProxyLeaseClient("http://fbref_proxy_filter:8900", control_token="t" * 32) as client:
        with pytest.raises(Exception):
            client.acquire(
                max_bytes=1024,
                ttl_seconds=60,
                metadata={
                    "source": "fbref",
                    "dag_id": "dag_ingest_fbref",
                    "run_id": "r1",
                    "task_id": "t1",
                    "canonical_url": "https://fbref.com/en/",
                },
            )
    assert lease_resp.closed is True
    assert created_sessions[-1].closed is True


def test_fetcher_closes_curl_session_on_setup_error_and_owned_lease_client_on_close(monkeypatch):
    closed_curl_sessions = []

    class _FakeCurlSession:
        def __init__(self, **_kwargs):
            self.cookies = {}
            self.headers = {}

        def close(self):
            closed_curl_sessions.append(self)

    curl_pkg = SimpleNamespace()
    curl_requests = SimpleNamespace(Session=_FakeCurlSession)
    monkeypatch.setitem(sys.modules, "curl_cffi", curl_pkg)
    monkeypatch.setitem(sys.modules, "curl_cffi.requests", curl_requests)

    with pytest.raises(ValueError):
        FBrefFetcher._create_http_session({"cookies": [("bad",)]})
    assert len(closed_curl_sessions) == 1

    fetcher = FBrefFetcher.__new__(FBrefFetcher)
    fetcher.persistent_http_session = True
    fetcher._persistent_session_id = "sess-1"
    fetcher._persistent_receipt = None
    fetcher._http_session = None
    fetcher._transport = None
    fetcher._owns_lease_client = True
    fetcher._lease_client = MagicMock()
    fetcher.finalize_metered_session = MagicMock(side_effect=RuntimeError("reconcile failed"))

    with pytest.raises(RuntimeError, match="reconcile failed"):
        fetcher.close()
    fetcher._lease_client.close_session.assert_called_once()


def test_typed_bronze_persist_table_snapshot_handles_opaque_seasons_and_mixed_case_columns():
    import pyarrow as pa
    from scrapers.fbref.bronze import columns_map_to_arrow_schema
    from scrapers.schemas.fbref import FBREF_SQUAD_ROSTER_SCHEMA
    from tests.unit.scrapers.test_fbref_generic_bronze import InMemoryPyIcebergWriter

    base_cols = {f.name.casefold(): "VARCHAR" for f in FBREF_SQUAD_ROSTER_SCHEMA}
    base_cols["source_row_index"] = "BIGINT"
    base_cols["season"] = "BIGINT"
    base_cols["games"] = "BIGINT"
    base_cols["games_starts"] = "BIGINT"
    base_cols["minutes"] = "BIGINT"
    base_cols["_ingested_at"] = "TIMESTAMP(6)"
    base_cols["mixedcol"] = "VARCHAR"
    base_cols["_parser_version"] = "VARCHAR"

    pywriter = InMemoryPyIcebergWriter()
    pre_schema = columns_map_to_arrow_schema(base_cols)
    pywriter.schemas[("bronze", "fbref_squad_roster")] = pre_schema
    pywriter.tables[("bronze", "fbref_squad_roster")] = pa.Table.from_pylist(
        [], schema=pre_schema
    )
    writer = FBrefTypedBronzeWriter(pywriter)

    for opaque_season, expected_year in (("apertura-2025", None), ("12345", None), ("2025-2026", 2025)):
        df = pd.DataFrame(
            [
                {
                    "source_target_id": "fbref:squad:abc",
                    "source_table_id": "stats_standard_9",
                    "source_table_caption": "Standard Stats",
                    "source_row_index": 0,
                    "source_competition_id": "9",
                    "source_season_id": opaque_season,
                    "squad_id": "18bb7c10",
                    "player": "Jane Roe",
                    "player_id": "p1",
                    "nationality": "ENG",
                    "position": "MF",
                    "age": "24",
                    "shirtnumber": "8",
                    "games": 10,
                    "games_starts": 9,
                    "minutes": 810,
                    "MixedCol": "val",
                }
            ]
        )
        result = DatasetParseResult(
            dataset="squad_roster",
            status=DatasetStatus.AVAILABLE,
            frame=df,
        )
        writer.persist_table_snapshot(
            result,
            context=None,
            run_id="00000000-0000-4000-8000-000000000001",
            source_target_id="fbref:squad:abc",
            season_id=opaque_season,
        )
        rows = [
            r
            for r in pywriter.tables[("bronze", "fbref_squad_roster")].to_pylist()
            if r["source_season_id"] == opaque_season
        ]
        assert len(rows) == 1
        assert rows[0]["mixedcol"] == "val"
        assert pywriter.evolve_calls == []
        observed = rows[0]["season"]
        if expected_year is None:
            assert observed is None
        else:
            assert int(observed) == expected_year


def test_raw_audit_closes_s3_client_and_cleans_temp_file_on_base_exception(tmp_path, monkeypatch):
    class _FakeS3Client:
        def __init__(self):
            self.closed = False

        def list_objects_v2(self, **_kwargs):
            return {
                "IsTruncated": False,
                "Contents": [
                    {"Key": "raw/fbref/a.json", "Size": 2, "ETag": '"e1"'},
                    {"Key": "raw/fbref/b.json", "Size": 2, "ETag": '"e2"'},
                ],
            }

        def close(self):
            self.closed = True

    fake_client = _FakeS3Client()
    monkeypatch.setattr(raw_audit, "_s3_list_client", lambda: fake_client)
    s3_store = SimpleNamespace(root="football/raw/fbref", filesystem=object())
    gen = raw_audit._walk_s3_raw_files(s3_store)  # type: ignore[arg-type]
    first = next(gen)
    assert first.path == "football/raw/fbref/a.json"
    gen.close()
    assert fake_client.closed is True

    # BaseException during _write_streaming_inventory_json cleans up .tmp-* file.
    dest = tmp_path / "raw_inventory_before.json"
    idx = raw_audit._InventoryIndex(
        connection=MagicMock(),
        summary={"schema_version": "v", "ok": True},
        database_path=tmp_path / "idx.sqlite3",
    )
    monkeypatch.setattr(os, "fsync", MagicMock(side_effect=SystemExit(99)))
    with pytest.raises(SystemExit):
        raw_audit._write_streaming_inventory_json(idx, dest)
    assert list(tmp_path.glob("*.tmp*")) == []
    assert list(tmp_path.glob(".*.tmp*")) == []


def test_live_waves_runner_log_confinement_and_trino_script_cleanup(tmp_path, monkeypatch):
    runner = _load_script(
        "fbref_live_waves_runner_test",
        "dags/scripts/run_fbref_live_waves.py",
    )
    monkeypatch.setattr(runner, "LOG_DIRECTORY", str(tmp_path / "logs"))
    with pytest.raises(ValueError, match="Invalid control_run_id"):
        runner._attach_run_log_file("../../outside")
    assert not (tmp_path / "outside.log").exists()

    root_logger = logging.getLogger()
    before_handlers = list(root_logger.handlers)
    monkeypatch.setattr(runner, "_arm_parent_death_containment", lambda _pid: None)
    monkeypatch.setattr(
        runner._ProcessGroupWatchdog,
        "start",
        classmethod(lambda cls: SimpleNamespace(disarm=lambda: None)),
    )
    monkeypatch.setattr(runner, "_run", lambda _args: 0)
    rc = runner.main(
        [
            "--control-run-id",
            "00000000-0000-4000-8000-000000000009",
            "--parent-pid",
            "999",
            "--worker-id",
            "w1",
            "--page-kinds",
            "match",
            "--run-type",
            "current",
            "--request-limit",
            "100",
            "--byte-limit-mb",
            "50",
            "--shard-size",
            "25",
            "--reservation-mb",
            "9",
            "--domain-interval-seconds",
            "6.1",
        ]
    )
    assert rc == 0
    assert list(root_logger.handlers) == before_handlers

    # dedup_fbref_schedule & purge_fbref_probe_seasons close cursor & conn on SystemExit.
    for mod_name, rel_path, argv in (
        ("dedup_sched_w2", "scripts/dedup_fbref_schedule.py", ["dedup_fbref_schedule.py"]),
        ("purge_probe_w2", "scripts/purge_fbref_probe_seasons.py", ["purge_fbref_probe_seasons.py", "--apply"]),
    ):
        mod = _load_script(mod_name, rel_path)
        events = []

        class _Cur:
            def execute(self, _sql):
                return None

            def fetchall(self):
                return [(10, 10, 0)] if "COUNT(DISTINCT" in mod_name or mod_name == "dedup_sched_w2" else [(5,)]

            def close(self):
                events.append("cur_close")
                raise ConnectionError("broken stream")

        class _Con:
            def cursor(self):
                return _Cur()

            def close(self):
                events.append("conn_close")
                raise ConnectionError("broken conn close")

        monkeypatch.setattr(mod, "get_conn", lambda _c=_Con: _c())
        monkeypatch.setattr(sys, "argv", argv)
        with pytest.raises(SystemExit):
            mod.main()
        assert events == ["cur_close", "conn_close"]


def test_lineup_coverage_prepare_tolerates_malformed_timestamps_and_ids():
    lineup_mod = _load_script(
        "report_fbref_lineup_coverage_w2",
        "scripts/report_fbref_lineup_coverage.py",
    )
    deployed = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
    cutoff = deployed + timedelta(days=14)
    snapshot = {
        "coverage": {"as_of": "not-a-timestamp", "start": "2026-11-01", "end": "2026-11-15"},
        "errors": [],
        "competitions": [
            {
                "competition_id": "9",
                "name": "Premier League",
                "gender": "male",
                "classification": "club",
                "crawl_state": "active",
                "present": True,
                "lifecycle_state": "present",
                "metadata": {"source_section": "Club Competitions"},
            }
        ],
        "seasons": [
            {
                "competition_id": "9",
                "season_id": "2026-2027",
                "is_current": True,
                "present": True,
                "lifecycle_state": "present",
            }
        ],
        "schedule_health": [{"competition_id": "9", "season_id": "2026-2027", "fetched": True}],
        "schedules": [],
        "observations": [],
    }
    control = {
        "as_of": "naive-or-corrupt",
        "cutoff_receipt": "rcpt-1",
        "editions": [
            {
                "competition_id": "9",
                "season_id": "2026-2027",
                "canonical_url": "https://fbref.com/en/matches/a071faa8/Match",
                "catalog_raw_key": "k1",
                "catalog_source": {"manifest_key": "k1"},
                "catalog_match_ids": [None, 123, "a071faa8"],
                "targets": [{"match_id": "a071faa8", "raw_key": "rk1"}],
                "match_proofs": [
                    {
                        "match_id": "a071faa8",
                        "raw_key": "rk1",
                        "fetched_at": "bad-timestamp",
                        "kickoff_at": "bad-kickoff",
                        "score": "2–1",
                    }
                ],
            }
        ],
    }

    result = lineup_mod.prepare(snapshot, control, deployed, cutoff)
    assert "snapshot_does_not_cover_window" in result["issues"]
    assert "unverified_cutoff_or_direct_registry" in result["issues"]
    assert "invalid_direct_id:" in result["issues"]
    assert "invalid_direct_id:123" in result["issues"]
    assert "direct_match_unconfirmed:a071faa8" in result["issues"]

    for malformed_control in (
        None,
        {"as_of": cutoff.isoformat(), "cutoff_receipt": "r1", "editions": None},
        {"as_of": cutoff.isoformat(), "cutoff_receipt": "r1", "editions": ["bad-row"]},
    ):
        malformed_result = lineup_mod.prepare(snapshot, malformed_control, deployed, cutoff)
        assert "unverified_cutoff_or_direct_registry" in malformed_result["issues"]


def test_acceptance_and_pipeline_tasks_close_trino_managers_without_masking_errors(monkeypatch):
    import utils.fbref_bronze_acceptance_tasks as acc_tasks
    import utils.fbref_pipeline_tasks as pipe_tasks

    closed = []

    class _FailingManager:
        def close(self):
            closed.append("manager_closed")
            raise ConnectionError("close stream error")

    pipe_tasks._close_trino_manager(_FailingManager())
    assert closed == ["manager_closed"]

    monkeypatch.setattr(
        pipe_tasks,
        "_control_store",
        lambda: SimpleNamespace(
            get_run=lambda _id: {
                "status": "succeeded",
                "metadata": {"execution_mode": "publishing", "publication_eligible": True},
            }
        ),
    )
    import scrapers.base.trino_manager as tm_mod

    monkeypatch.setattr(
        tm_mod,
        "TrinoTableManager",
        MagicMock(side_effect=AssertionError("Trino must not be called")),
    )
    monkeypatch.setattr(
        pipe_tasks,
        "_pyiceberg_bronze_writer",
        lambda: SimpleNamespace(
            probe_table_schema=lambda *_a: object(),
            scan_keys=MagicMock(side_effect=RuntimeError("primary iceberg failure")),
        ),
    )
    with pytest.raises(RuntimeError, match="primary iceberg failure"):
        pipe_tasks.validate_fbref_publication_scope(
            control_run_id="00000000-0000-4000-8000-000000000005"
        )

    # parse_fbref_acceptance_replay closes manager even if profile validation fails before replay.
    replay_conn = MagicMock()
    replay_conn.close.side_effect = ConnectionError("broken close")
    replay_mgr = SimpleNamespace(_conn=replay_conn)
    fake_pipeline = SimpleNamespace(
        batch_persist_enabled=False,
        control=SimpleNamespace(get_run=lambda _id: {"status": "failed", "run_type": "replay"}),
    )
    monkeypatch.setattr(
        acc_tasks,
        "_acceptance_replay_pipeline",
        lambda **_kwargs: (fake_pipeline, replay_mgr),
    )
    with pytest.raises(acc_tasks.FBrefAcceptanceError, match="Replay parser profile differs"):
        acc_tasks.parse_fbref_acceptance_replay(
            airflow_run_id="manual__1",
            dag_id="dag_replay_fbref_bronze",
            source_control_run_id="00000000-0000-4000-8000-000000000007",
        )
    replay_conn.close.assert_called_once()
    assert replay_mgr._conn is None

    # run_fbref_live_waves closes Popen stdout/stderr pipes in finally on timeout.
    stdout_pipe = MagicMock()
    stderr_pipe = MagicMock()
    fake_proc = SimpleNamespace(
        pid=43210,
        returncode=1,
        stdout=stdout_pipe,
        stderr=stderr_pipe,
        communicate=MagicMock(side_effect=subprocess.TimeoutExpired(cmd=["x"], timeout=1)),
        poll=MagicMock(return_value=1),
    )
    monkeypatch.setattr(pipe_tasks, "_legacy_scraper_python", lambda: "/bin/true")

    def _fake_spawn(_cmd, lifecycle, *_args):
        lifecycle.process = fake_proc
        lifecycle.process_group_id = 43210

    monkeypatch.setattr(pipe_tasks, "_spawn_live_runner", _fake_spawn)
    monkeypatch.setattr(pipe_tasks, "_terminate_process_group", lambda *_a: ("", ""))
    monkeypatch.setattr(pipe_tasks, "_abort_failed_live_subprocess", lambda **_kw: None)

    with pytest.raises(RuntimeError, match="exceeded"):
        pipe_tasks.run_fbref_live_waves(
            airflow_run_id="manual__1",
            dag_id="dag_ingest_fbref",
            worker_id="w1",
            page_kinds=("match",),
            run_type="current",
            request_limit=100,
            byte_limit_mb=50,
            shard_size=25,
            reservation_mb=9,
            max_batches=1,
        )
    stdout_pipe.close.assert_called_once()
    stderr_pipe.close.assert_called_once()
