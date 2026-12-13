"""Regression tests for WhoScored Bronze Wave 2A runtime hardening."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from pyarrow import fs

from dags.scripts import (
    run_whoscored_backfill_item as backfill_item,
    run_whoscored_scraper as runner,
    whoscored_criterion as criterion,
    whoscored_frozen_dq as frozen_dq,
)
from scrapers.whoscored import history, parsers, raw_store, stage_feeds
from scrapers.whoscored.domain import SeasonFormat, WhoScoredScope
from scrapers.whoscored.raw_store import (
    RawObjectCorrupt,
    RawStoreError,
    RawTarget,
    WhoScoredRawStore,
    match_page_target,
)
from scrapers.whoscored.repository import WhoScoredRepository, WhoScoredScopeRowSpool
from scrapers.whoscored.service import WhoScoredIngestService
from scrapers.whoscored.source_circuit import SharedSourceCircuit
from scrapers.whoscored.transport import (
    DailyByteCounter,
    JsonlRequestLedger,
    ProxyUnavailable,
    WhoScoredTransport,
)
from scripts import whoscored_raw_backup as raw_backup


SCOPE = WhoScoredScope("ENG-Premier League", "2526", SeasonFormat.SPLIT_YEAR)


@pytest.mark.unit
def test_raw_store_rejects_traversal_and_bounds_gzip_decompression(
    tmp_path, monkeypatch
) -> None:
    with pytest.raises(ValueError, match="page_kind"):
        RawTarget(
            source="whoscored",
            page_kind="../escape",
            target_id="whoscored:match:1",
            canonical_url="https://www.whoscored.com/Matches/1/Live",
            source_ids={"game_id": "1"},
        )

    store = WhoScoredRawStore(fs.LocalFileSystem(), str(tmp_path / "raw"))
    for bad_rel in ("", "/abs/path.json", "../up.json", "a/../b.json", "a\\b.json"):
        with pytest.raises(RawStoreError, match="Unsafe raw-store relative path"):
            store._path(bad_rel)

    target = match_page_target(12345)
    record = store.store_bytes(
        target,
        b"<html>valid</html>",
        content_type="text/html",
        fetched_at="2026-12-06T00:00:00Z",
    )
    monkeypatch.setattr(raw_store, "MAX_RAW_DECODED_BYTES", 64)
    incompressible_target = match_page_target(12346)
    incompressible = bytes(range(60))
    store.store_bytes(
        incompressible_target,
        incompressible,
        content_type="application/octet-stream",
        fetched_at="2026-12-06T00:00:01Z",
    )
    loaded_bytes, _loaded_rec = store.load_bytes(incompressible_target)
    assert loaded_bytes == incompressible

    with pytest.raises(RawStoreError, match="exceeding 64 bytes"):
        store.store_bytes(
            match_page_target(12347),
            b"X" * 65,
            content_type="text/html",
            fetched_at="2026-12-06T00:00:02Z",
        )

    bomb_bytes = gzip.compress(b"A" * 512, compresslevel=6, mtime=0)
    (tmp_path / "raw" / record.blob_key).write_bytes(bomb_bytes)

    with pytest.raises(RawObjectCorrupt, match="exceeds 64 bytes"):
        store.load_bytes(target)
    quarantine_dir = tmp_path / "raw" / "quarantine" / "targets" / "match"
    assert any(quarantine_dir.rglob("*.json"))


@pytest.mark.unit
def test_raw_store_locks_close_handle_when_fchmod_fails(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("WHOSCORED_RAW_LOCK_DIR", str(tmp_path / "locks"))
    store = WhoScoredRawStore(fs.LocalFileSystem(), str(tmp_path / "raw"))
    target = match_page_target(99)
    opened: list[object] = []
    real_open = Path.open

    def tracking_open(self, *args, **kwargs):
        handle = real_open(self, *args, **kwargs)
        opened.append(handle)
        return handle

    monkeypatch.setattr(Path, "open", tracking_open)
    monkeypatch.setattr(os, "fchmod", MagicMock(side_effect=PermissionError("denied")))

    with pytest.raises(PermissionError, match="denied"):
        with store.target_lock(target):
            pass
    with pytest.raises(PermissionError, match="denied"):
        with store.snapshot_lock(exclusive=False):
            pass
    assert len(opened) == 2
    assert all(h.closed for h in opened)  # type: ignore[attr-defined]


@pytest.mark.unit
def test_parse_schedule_json_deduplicates_identical_dated_rows_and_preserves_bigints() -> None:
    fixture = {
        "id": 1958270,
        "startTimeUtc": "2026-08-15T14:00:00Z",
        "homeTeamId": 13,
        "homeTeamName": "Arsenal",
        "awayTeamId": 15,
        "awayTeamName": "Chelsea",
        "status": 6,
        "stageId": 24500,
        "stageName": "Premier League",
        "matchIsOpta": True,
        "hasPreview": True,
    }
    payload = {
        "tournaments": [
            {
                "regionId": 252,
                "regionName": "England",
                "tournamentId": 2,
                "tournamentName": "Premier League",
                "seasonId": 10316,
                "seasonName": "2025/2026",
                "stageId": 24500,
                "stageName": "Premier League",
                "matches": [dict(fixture), dict(fixture)],
            }
        ]
    }
    parsed = parsers.parse_schedule_json(payload, scope=SCOPE, stage_id=24500)
    assert len(parsed.rows) == 1
    assert parsed.rows[0]["game_id"] == 1958270
    assert parsed.rows[0]["date"] == datetime(2026, 8, 15, 14, 0, 0)

    conflicting = dict(fixture, status=1)
    payload["tournaments"][0]["matches"] = [dict(fixture), conflicting]
    with pytest.raises(parsers.WhoScoredParseError, match="conflicting rows"):
        parsers.parse_schedule_json(payload, scope=SCOPE, stage_id=24500)

    large_id = (1 << 53) + 1
    assert parsers._optional_int(large_id, "opta_id") == large_id
    assert parsers._optional_int(str(large_id), "opta_id") == large_id


@pytest.mark.unit
def test_stage_feeds_cards_rejects_boolean_event_code() -> None:
    payload = [[
        [13, "Arsenal", "arsenal", [[[[True, 2]]]]]
    ]]
    with pytest.raises(parsers.WhoScoredParseError):
        stage_feeds.parse_stage_team_feed(
            payload,
            scope=SCOPE,
            stage_id=24500,
            feed_type=18,
        )


@pytest.mark.unit
def test_criterion_age_hours_converts_timezone_offsets_to_utc() -> None:
    now_naive_utc = datetime(2026, 9, 29, 12, 0, 0)
    # 14:00+03:00 == 11:00 UTC -> 1.0 hour before 12:00 UTC.
    assert criterion._age_hours("2026-09-29T14:00:00+03:00", now_naive_utc) == pytest.approx(
        1.0
    )
    now_aware = datetime(2026, 9, 29, 15, 0, 0, tzinfo=timezone(timedelta(hours=3)))
    assert criterion._age_hours(datetime(2026, 9, 29, 10, 30, 0), now_aware) == pytest.approx(
        1.5
    )


@pytest.mark.unit
def test_transport_rotation_init_and_close_isolation(monkeypatch) -> None:
    for bad in (True, -0.1, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="finite and >= 0"):
            WhoScoredTransport(
                direct_http_session=MagicMock(),
                direct_fs_client=MagicMock(),
                direct_http_retry_backoff_seconds=bad,  # type: ignore[arg-type]
            )

    created_sessions: list[MagicMock] = []

    def session_factory(proxy_url):
        if proxy_url == "http://u:p@bad:10001":
            raise RuntimeError("proxy session init failed")
        sess = MagicMock()
        sess.proxy_url = proxy_url
        created_sessions.append(sess)
        return sess

    transport = WhoScoredTransport(
        http_session_factory=session_factory,
        direct_fs_client=MagicMock(),
    )
    initial_session = transport._direct_http
    transport._pool_proxy_url = "http://u:p@good:10000"
    transport._pool_manager = SimpleNamespace(
        get_http_proxy_url=lambda excluded_http_urls=None: "http://u:p@bad:10001"
    )
    with pytest.raises(RuntimeError, match="proxy session init failed"):
        transport._rotate_pool_proxy(reason="test")
    assert transport._pool_proxy_url == "http://u:p@good:10000"
    assert transport._direct_http is initial_session

    # Constructor closes owned HTTP session if FlareSolverrClient init raises.
    owned_http = MagicMock()
    monkeypatch.setattr(
        "scrapers.whoscored.transport.FlareSolverrClient",
        MagicMock(side_effect=RuntimeError("fs init boom")),
    )
    with pytest.raises(RuntimeError, match="fs init boom"):
        WhoScoredTransport(http_session_factory=lambda _p: owned_http)
    owned_http.close.assert_called_once()

    # close() isolates _direct_http.close() failure so _direct_fs.close() still runs.
    bad_http = MagicMock()
    bad_http.close.side_effect = RuntimeError("http close failed")
    fs_client = MagicMock()
    t2 = WhoScoredTransport(direct_http_session=bad_http, direct_fs_client=fs_client)
    t2.close()
    bad_http.close.assert_called_once()
    fs_client.close.assert_called_once()


@pytest.mark.unit
def test_repository_service_frozen_dq_and_backup_close_owned_resources(
    tmp_path, monkeypatch
) -> None:
    # 1. WhoScoredRepository closes owned writer/trino, preserves injected ones.
    fake_trino = MagicMock()
    writer_close = MagicMock()

    class _FakeWriter:
        def __init__(self, *, catalog: str = "iceberg") -> None:
            self.catalog = catalog
            self.budget = MagicMock()

        def _get_trino_manager(self):
            return fake_trino

        def close(self) -> None:
            writer_close()

    monkeypatch.setattr(
        "scrapers.whoscored.repository.WhoScoredWriter",
        _FakeWriter,
    )
    with WhoScoredRepository() as owned_repo:
        assert owned_repo.trino is fake_trino
    fake_trino.close.assert_called_once()
    writer_close.assert_called_once()

    injected_trino = MagicMock()
    injected_writer = MagicMock()
    with WhoScoredRepository(writer=injected_writer, trino=injected_trino):
        pass
    injected_trino.close.assert_not_called()
    injected_writer.close.assert_not_called()

    # Partial injection: WhoScoredRepository(trino=...) must NOT close injected trino.
    trino_only = MagicMock()
    writer_close.reset_mock()
    with WhoScoredRepository(trino=trino_only) as repo_trino_only:
        assert repo_trino_only.writer._trino_manager is trino_only
    trino_only.close.assert_not_called()
    writer_close.assert_called_once()

    # Partial injection: WhoScoredRepository(writer=...) must NOT close writer's trino.
    writer_trino = MagicMock()
    writer_only = MagicMock(_get_trino_manager=MagicMock(return_value=writer_trino))
    with WhoScoredRepository(writer=writer_only):
        pass
    writer_trino.close.assert_not_called()
    writer_only.close.assert_not_called()

    # discover_catalog closes owned repository when snapshot load raises Exception.
    owned_cat_repo = MagicMock()
    owned_cat_repo.load_catalog_generation_snapshot.side_effect = RuntimeError(
        "trino snapshot timeout"
    )
    monkeypatch.setattr(
        "scrapers.whoscored.service.WhoScoredRepository",
        MagicMock(return_value=owned_cat_repo),
    )
    cat_res = WhoScoredIngestService.discover_catalog(as_of_date=date(2026, 9, 29))
    assert any("trino snapshot timeout" in e for e in cat_res.errors)
    owned_cat_repo.close.assert_called_once()

    # 2. stage_frozen_population closes internally constructed WhoScoredWriter on error.
    dq_trino = MagicMock()
    dq_trino._execute.side_effect = RuntimeError("ddl failed")
    dq_writer = MagicMock(
        _get_trino_manager=MagicMock(return_value=dq_trino),
        _trino_manager=dq_trino,
    )
    monkeypatch.setattr(
        "scrapers.whoscored.trino.WhoScoredWriter",
        MagicMock(return_value=dq_writer),
    )
    empty_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    valid_pop = {
        "population_sha256": "a" * 64,
        "plan_id": "b" * 64,
        "checkpoint": {"sha256": "c" * 64},
        "scope_stages": [],
        "matches": [],
        "player_ids": [],
        "counts": {"scopes": 0, "matches": 0, "previews": 0, "players": 0},
    }
    assert frozen_dq._EMPTY_RELATION_SHA256 == empty_hash
    with pytest.raises(RuntimeError, match="ddl failed"):
        frozen_dq.stage_frozen_population(valid_pop)
    dq_writer.close.assert_called_once()
    dq_trino.close.assert_called_once()

    # 3. verify_s3_compliance_retention closes owned boto3 S3 control client.
    monkeypatch.setenv("WHOSCORED_BACKUP_DESTINATION_RETENTION_MODE", "object-lock")
    fake_s3 = MagicMock()
    fake_s3.get_bucket_versioning.side_effect = RuntimeError("s3 denied")
    monkeypatch.setattr(raw_backup, "open_s3_control_client", lambda role: fake_s3)
    with pytest.raises(RawStoreError, match="cannot be verified"):
        raw_backup.verify_s3_compliance_retention(
            "s3://backup-bucket/prefix",
            [{"key": "obj.raw", "bytes": 10}],
        )
    fake_s3.close.assert_called_once()

    # 4. run_whoscored_backfill_item closes repository on failure.
    item_repo = MagicMock()
    item_repo.ensure_schema.side_effect = RuntimeError("schema boom")
    monkeypatch.setattr(runner, "_new_repository", lambda: item_repo)
    monkeypatch.delenv("WHOSCORED_SCHEMA_READY", raising=False)
    fake_state = MagicMock()
    fake_state.load_plan.return_value = {"provenance": {"catalog_batch_id": "cat-1"}}
    fake_state.work_completed.return_value = False
    out_file = tmp_path / "item_out.json"
    rc = backfill_item._run_work_item(
        state=fake_state,
        queue_id="q1",
        plan_id="d" * 64,
        item={"scope": "ENG-Premier League=2526", "work_id": "w1", "kind": "roster"},
        output=str(out_file),
    )
    assert rc == 1
    item_repo.close.assert_called_once()

    # 5. WhoScoredIngestService closes owned repo/transport when init fails mid-way.
    svc_repo = MagicMock()
    svc_repo.load_discovered_catalog.side_effect = LookupError("empty catalog")
    monkeypatch.setattr(
        "scrapers.whoscored.service.WhoScoredRepository",
        MagicMock(return_value=svc_repo),
    )
    with pytest.raises(LookupError, match="unavailable"):
        WhoScoredIngestService(SCOPE)
    svc_repo.close.assert_called_once()


@pytest.mark.unit
def test_scope_spool_and_commit_locks_clean_up_on_interrupt(
    tmp_path, monkeypatch
) -> None:
    spool_dir = tmp_path / "spools"
    spool_dir.mkdir()
    real_connect = sqlite3.connect

    def broken_connect(path, *args, **kwargs):
        conn = real_connect(path, *args, **kwargs)
        conn.close()
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(sqlite3, "connect", broken_connect)
    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
        WhoScoredScopeRowSpool(
            table="whoscored_schedule",
            league="ENG-Premier League",
            season="2526",
            directory=str(spool_dir),
        )
    assert list(spool_dir.iterdir()) == []
    monkeypatch.setattr(sqlite3, "connect", real_connect)

    # _commit_locks closes opened file handle if flock raises KeyboardInterrupt.
    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path / "commit_locks"))
    repo = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())
    opened_handles: list[object] = []
    real_open = Path.open

    def track_open(self, *args, **kwargs):
        h = real_open(self, *args, **kwargs)
        opened_handles.append(h)
        return h

    monkeypatch.setattr(Path, "open", track_open)
    monkeypatch.setattr(
        "scrapers.whoscored.repository.fcntl.flock",
        MagicMock(side_effect=KeyboardInterrupt()),
    )
    with pytest.raises(KeyboardInterrupt):
        with repo._commit_locks(["batch-1"]):
            pass
    assert len(opened_handles) == 1
    assert opened_handles[0].closed  # type: ignore[attr-defined]


@pytest.mark.unit
def test_atomic_writers_and_source_circuit_clean_up_on_base_exception(
    tmp_path, monkeypatch
) -> None:
    target_path = tmp_path / "report.json"
    monkeypatch.setattr(os, "fchmod", MagicMock(side_effect=KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        runner._write_bytes_atomically(target_path, b"{}", replace=True)
    assert list(tmp_path.glob(".*")) == []

    # DailyByteCounter & JsonlRequestLedger work cleanly and leave no temp files.
    monkeypatch.undo()
    ledger = JsonlRequestLedger(str(tmp_path / "request_ledger.jsonl"), daily_files=True)
    ledger.append({"event": "ok", "bytes": 42})
    counter = DailyByteCounter(tmp_path / "request_ledger.day.json")
    counter.update("2026-12-06", "current", 128)
    assert json.loads((tmp_path / "request_ledger.day.json").read_text()) == {
        "2026-12-06": {"current": 128}
    }

    # write_inventory unlinks temp file on BaseException during replace.
    valid_inv = {
        "inventory_version": raw_backup.INVENTORY_VERSION,
        "created_at": "2026-12-06T00:00:02Z",
        "snapshot_started_at": "2026-12-06T00:00:00Z",
        "snapshot_completed_at": "2026-12-06T00:00:01Z",
        "snapshot_consistency": "localexecutor-cut-flock-v1",
        "source_uri": "s3://football/raw/whoscored",
        "object_count": 0,
        "total_bytes": 0,
        "objects_sha256": raw_backup._inventory_digest([]),
        "objects": [],
    }
    valid_inv["inventory_sha256"] = raw_backup._document_digest(valid_inv)
    inv_path = tmp_path / "inv.json"
    monkeypatch.setattr(os, "replace", MagicMock(side_effect=KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        raw_backup.write_inventory(inv_path, valid_inv)
    assert list(tmp_path.glob("*.tmp")) == []

    # SharedSourceCircuit._open_parent closes fds on KeyboardInterrupt.
    circuit = SharedSourceCircuit(tmp_path / "sub" / "circuit.json")
    monkeypatch.setattr(os, "fchmod", MagicMock(side_effect=KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        circuit._open_parent(create=True)


@pytest.mark.unit
def test_history_run_chunk_does_not_mask_primary_exception_during_unwind(
    tmp_path,
) -> None:
    from tests.unit.scrapers.test_whoscored_history import setup_chunk

    kwargs, _s, _repo, service = setup_chunk(tmp_path)
    service.probe_egress.side_effect = ProxyUnavailable("residential pool dead")
    kwargs["checkpoint"].release = MagicMock(
        side_effect=RuntimeError("history scope lease was lost")
    )
    bad_traffic = MagicMock(side_effect=RuntimeError("sqlite locked"))

    with pytest.raises(ProxyUnavailable, match="residential pool dead"):
        history.run_chunk(**kwargs, collect_traffic=bad_traffic)


@pytest.mark.unit
def test_history_workers_timeout_and_reap_orphans_on_interrupt(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("WHOSCORED_HISTORY_WORKER_TIMEOUT_SECONDS", "0.05")
    terminated: list[int] = []

    class HungWorker:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.pid = -1  # exercise .terminate() fallback safely in tests
            self._alive = True

        def poll(self):
            return None if self._alive else -15

        def wait(self, timeout=None):
            if self._alive:
                raise subprocess.TimeoutExpired(cmd="worker", timeout=timeout or 0.05)
            return -15

        def terminate(self):
            terminated.append(self.idx)
            self._alive = False

        def kill(self):
            self._alive = False

    monkeypatch.setattr(
        runner,
        "_spawn_history_worker",
        lambda _args, idx, _count, _out: HungWorker(idx),
    )
    report = runner._new_report("history", [])
    args = SimpleNamespace(
        output=str(tmp_path / "history_out.json"),
        split_lanes="true",
        transport_policy="direct_only",
    )
    runner._run_history_workers(args, report, 2)
    assert terminated == [0, 1]
    assert [w["reason"] for w in report["history"]["workers"]] == ["timeout", "timeout"]
    assert len(report["error_details"]) == 2

    # SIGTERM received while waiting reaps detached workers and restores handler.
    sigterm_reaped: list[int] = []
    killpg_calls: list[tuple[int, int]] = []
    monkeypatch.setattr(
        os, "killpg", lambda pgid, sig: killpg_calls.append((pgid, sig))
    )

    class BoolPidWorker:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.pid = True  # bool must never be treated as pgid 1
            self._alive = True

        def poll(self):
            return None if self._alive else -15

        def wait(self, timeout=None):
            if self.idx == 0 and self._alive:
                os.kill(os.getpid(), signal.SIGTERM)
            return -15

        def terminate(self):
            sigterm_reaped.append(self.idx)
            self._alive = False

        def kill(self):
            self._alive = False

    prev_handler = signal.getsignal(signal.SIGTERM)
    monkeypatch.setattr(
        runner,
        "_spawn_history_worker",
        lambda _args, idx, _count, _out: BoolPidWorker(idx),
    )
    with pytest.raises(SystemExit) as exc_info:
        runner._run_history_workers(args, runner._new_report("history", []), 2)
    assert exc_info.value.code == 128 + int(signal.SIGTERM)
    assert sigterm_reaped == [0, 1]
    assert killpg_calls == []
    assert signal.getsignal(signal.SIGTERM) == prev_handler


@pytest.mark.unit
def test_whoscored_trino_manager_sets_request_timeout_and_disables_dynamic_filtering(
    tmp_path, monkeypatch
) -> None:
    import trino as trino_pkg
    from scrapers.whoscored import trino as ws_trino

    monkeypatch.setenv("TRINO_SRC_WHOSCORED_PASSWORD", "test-secret")
    captured: dict[str, object] = {}

    def fake_connect(**kwargs):
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(trino_pkg.dbapi, "connect", fake_connect)
    mgr = ws_trino.WhoScoredTrinoManager(
        budget=ws_trino.TrinoBudget(tmp_path)
    )
    mgr._create_connection()

    assert captured["request_timeout"] == 300.0
    assert captured["max_attempts"] == 1
    assert captured["verify"] is False
    props = captured["session_properties"]
    assert isinstance(props, dict)
    assert props["enable_dynamic_filtering"] == "false"
    assert props["query_max_run_time"] == f"{ws_trino.WRITE_TIMEOUT}s"
