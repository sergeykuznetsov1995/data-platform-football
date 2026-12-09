"""Comprehensive regression tests for ESPN Bronze Wave 2A runtime hardening."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from pyarrow import fs

from deploy.espn import auto_deliver, espn_stall_watch
from scrapers.espn import (
    attempts,
    bronze_rows,
    deep,
    editions_store,
    gate as gate_mod,
    history,
    journal,
    measure_pace,
    pace_benchmark,
    raw_store,
    reparse_raw,
    trino_manager,
    wave,
)
from scrapers.espn.models import SeasonType
from scrapers.espn.raw_store import EspnRawStore, RawTargetCorrupt, RawWriteQueue
from scrapers.espn.transport import EspnHttpClient
from scrapers.espn.transport_contracts import (
    CanonicalTarget,
    EndpointType,
    RequestLedgerEntry,
    canonicalize_target,
)
from scripts import espn_history_host


@pytest.mark.unit
def test_raw_store_bounds_gzip_decompression_and_rolls_back_pending_on_interrupt(
    tmp_path, monkeypatch
) -> None:
    store = EspnRawStore(fs.LocalFileSystem(), str(tmp_path / "raw"))
    target: CanonicalTarget = canonicalize_target(
        "https://site.web.api.espn.com/apis/site/v2/sports/soccer/eng.1/summary",
        {"event": "401"},
    )
    prepared = store.prepare(
        target,
        EndpointType.SUMMARY,
        b'{"ok":true}',
        http_status=200,
        direct_bytes=11,
        fetched_at="2026-12-06T00:00:00+00:00",
        transport_origin="https://site.web.api.espn.com",
    )
    store.write(prepared)
    rec = prepared.record
    monkeypatch.setattr(raw_store, "MAX_RAW_DECODED_BYTES", 64)
    bomb = gzip.compress(b"A" * 1024, compresslevel=6, mtime=0)
    (tmp_path / "raw" / rec.blob_key).write_bytes(bomb)

    with pytest.raises(RawTargetCorrupt, match="Invalid ESPN gzip blob"):
        store.load(target)
    with pytest.raises(RawTargetCorrupt, match="Invalid ESPN gzip blob"):
        store.load_exact(rec.raw_uri, rec.content_hash)

    # RawWriteQueue.put rolls back _pending if _queue.put raises BaseException.
    monkeypatch.undo()
    write_q = RawWriteQueue(store, maxsize=1)
    real_q_put = write_q._queue.put
    monkeypatch.setattr(
        write_q._queue, "put", MagicMock(side_effect=KeyboardInterrupt())
    )
    with pytest.raises(KeyboardInterrupt):
        write_q.put(
            target,
            EndpointType.SUMMARY,
            b'{"queued":false}',
            http_status=200,
            direct_bytes=16,
            fetched_at="2026-12-06T00:00:01+00:00",
            transport_origin="https://site.web.api.espn.com",
        )
    assert write_q.pending(target) is None
    monkeypatch.setattr(write_q._queue, "put", real_q_put)
    write_q.close()


@pytest.mark.unit
def test_http_client_rejects_nan_bool_timeouts_and_closes_only_owned_session(
    tmp_path,
) -> None:
    store = EspnRawStore(fs.LocalFileSystem(), str(tmp_path / "raw"))
    gate = gate_mod.TransportGate(lane="live", state_path=tmp_path / "gate.json")
    for bad in (True, False, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="finite number"):
            EspnHttpClient(gate=gate, raw_store=store, connect_timeout=bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="finite number"):
            EspnHttpClient(gate=gate, raw_store=store, read_timeout=bad)  # type: ignore[arg-type]

    owned_client = EspnHttpClient(gate=gate, raw_store=store)
    owned_session_close = MagicMock(wraps=owned_client.session.close)
    owned_client.session.close = owned_session_close  # type: ignore[method-assign]
    owned_client.close()
    owned_session_close.assert_called_once()

    external_session = MagicMock()
    borrowed_client = EspnHttpClient(gate=gate, raw_store=store, session=external_session)
    borrowed_client.close()
    external_session.close.assert_not_called()


@pytest.mark.unit
def test_espn_iceberg_writer_and_dags_close_owned_resources_and_validate_inputs(
    monkeypatch,
) -> None:
    from tests.unit.dags.conftest import _install_airflow_stubs

    _install_airflow_stubs()
    from deploy.espn.dags import dag_espn_current, dag_espn_history

    fake_mgr = MagicMock()
    writer = trino_manager.EspnIcebergWriter()
    writer._trino_manager = fake_mgr
    writer.close()
    fake_mgr.close.assert_called_once()
    assert writer._trino_manager is None

    # dag_espn_current._window rejects non-mapping conf with ValueError.
    with pytest.raises(ValueError, match="JSON object"):
        dag_espn_current._window({"dag_run": SimpleNamespace(conf=["bad"])})

    # dag_espn_current._map_outcomes rejects bool and negative match/disposition counts.
    bad_bool = {
        "slug": "eng.1",
        "season_year": 2026,
        "state": wave.GREEN,
        "matches": True,
        "dispositions": {"captured": 1},
    }
    mapped = dag_espn_current._map_outcomes(bad_bool, {("eng.1", 2026)}, "success")
    assert mapped[("eng.1", 2026)]["state"] == wave.RED

    bad_neg = {
        "slug": "eng.1",
        "season_year": 2026,
        "state": wave.GREEN,
        "matches": 1,
        "dispositions": {"captured": -1},
    }
    mapped_neg = dag_espn_current._map_outcomes(bad_neg, {("eng.1", 2026)}, "success")
    assert mapped_neg[("eng.1", 2026)]["state"] == wave.RED

    # dag_espn_history._run_start normalizes naive start_date to UTC.
    naive_start = datetime(2026, 12, 6, 5, 0, 0)
    resolved = dag_espn_history._run_start(
        {"dag_run": SimpleNamespace(start_date=naive_start)}
    )
    assert resolved == datetime(2026, 12, 6, 5, 0, 0, tzinfo=timezone.utc)

    # dag_espn_history.run_history closes trino as well as client.
    trino_close = MagicMock()
    client_close = MagicMock()
    monkeypatch.setattr(
        dag_espn_history,
        "_trino",
        lambda: SimpleNamespace(connection=MagicMock(), close=trino_close),
    )
    monkeypatch.setattr(
        dag_espn_history,
        "_client",
        lambda: SimpleNamespace(close=client_close),
    )
    monkeypatch.setattr(dag_espn_history, "_run_deep", lambda *_a, **_k: {"reason": "ok"})
    monkeypatch.setattr(
        history,
        "history_stopped",
        lambda _p: False,
    )
    monkeypatch.setattr(
        history,
        "run_history",
        lambda **_kw: SimpleNamespace(as_dict=lambda: {"reason": "done", "matches": 0}),
    )
    res = dag_espn_history.run_history(
        dag_run=SimpleNamespace(start_date=naive_start), run_id="r1"
    )
    assert res["reason"] == "done"
    client_close.assert_called_once()
    trino_close.assert_called_once()


@pytest.mark.unit
def test_measure_pace_reparse_and_history_host_hardening(tmp_path, monkeypatch) -> None:
    # validate_state rejects path-traversal measurement_id.
    bad_state = {
        "version": measure_pace.SCHEMA_VERSION,
        "policy_hash": "p",
        "workload_hash": "w",
        "measurement_id": "../escape",
        "step": 0,
        "accepted_step": 0,
        "start": 1.0,
        "heartbeat": 1.0,
        "epoch": 1.0,
        "cursor": 0,
    }
    with pytest.raises(ValueError, match="measurement_id"):
        measure_pace.validate_state(bad_state, "p", "w")

    fake_store = SimpleNamespace(get=lambda: {"measurement_id": "../escape"})
    with pytest.raises(ValueError, match="measurement_id"):
        pace_benchmark.benchmark(MagicMock(), fake_store, tmp_path, [1, 2], count=1)

    # reparse_raw.main closes trino and writes report atomically without leftover .tmp.
    trino_closed = MagicMock()
    monkeypatch.setattr(
        trino_manager,
        "EspnTrinoTableManager",
        lambda: SimpleNamespace(close=trino_closed),
    )
    monkeypatch.setattr(
        reparse_raw,
        "EspnRawStore",
        SimpleNamespace(from_env=lambda: object()),
    )
    monkeypatch.setattr(reparse_raw, "run", lambda *_a, **_kw: {"batches": 2, "ok": True})
    report_file = tmp_path / "out" / "write-report.json"
    reparse_raw.main(
        [
            "--manifest",
            str(tmp_path / "m.csv"),
            "--editions",
            str(tmp_path / "e.json"),
            "--write",
            "--report",
            str(report_file),
        ]
    )
    trino_closed.assert_called_once()
    assert json.loads(report_file.read_text(encoding="utf-8")) == {"batches": 2, "ok": True}
    assert list(report_file.parent.glob("*.tmp*")) == []

    # espn_history_host REMOTE_CODE rejects bool counters and closes client.
    host_closed = MagicMock()

    def fake_exec_query(sql: str):
        if "espn_history_queue_v1" in sql:
            return [(True, 0, 0, 0, 0, 0, 0)]
        return [(0, 0)]

    ns = {
        "__builtins__": __builtins__,
    }
    monkeypatch.setattr(
        trino_manager,
        "EspnTrinoTableManager",
        lambda: SimpleNamespace(execute_query=fake_exec_query, close=host_closed),
    )
    monkeypatch.setattr("sys.argv", ["remote", "2026-12-05"])
    captured: list[str] = []
    monkeypatch.setattr("builtins.print", lambda s: captured.append(str(s)))
    exec(espn_history_host.REMOTE_CODE, ns)
    host_closed.assert_called_once()
    assert captured == ["• ESPN история 05.12: не посчитано ⚠️"]


@pytest.mark.unit
def test_auto_deliver_build_root_readonly_before_replace_and_stall_watch_hardening(
    tmp_path, monkeypatch
) -> None:
    # build_root makes contents read-only BEFORE os.replace(tmp, root), and cleans tmp on failure.
    repo = tmp_path / "repo"
    repo.mkdir()
    release_parent = tmp_path / "releases"
    release_parent.mkdir()
    sha = "a" * 40
    paths = auto_deliver.Paths(
        repo=repo,
        deploy_dir=tmp_path / "deploy",
        release_parent=release_parent,
        tg_env=tmp_path / "tg.env",
        env_file=tmp_path / "espn.env",
    )

    class FakeHost:
        def __init__(self) -> None:
            self.paths = paths

        def run(self, cmd, timeout=60):
            # cmd[-4] is str(tmp)
            target_tmp = Path(cmd[6])
            (target_tmp / "sub").mkdir(parents=True, exist_ok=True)
            (target_tmp / "sub" / "file.py").write_text("x = 1\n", encoding="utf-8")
            return 0, "", ""

    observed_modes_at_replace: list[int] = []
    real_replace = os.replace

    def checking_replace(src, dst):
        src_p = Path(src)
        if src_p.name.endswith(".tmp") and (src_p / "sub" / "file.py").exists():
            observed_modes_at_replace.append((src_p / "sub" / "file.py").stat().st_mode & 0o222)
            observed_modes_at_replace.append(src_p.stat().st_mode & 0o222)
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", checking_replace)
    built = auto_deliver.build_root(FakeHost(), sha)  # type: ignore[arg-type]
    assert built.is_dir()
    assert observed_modes_at_replace == [0, 0]

    # Interrupted build_root removes readonly tmp cleanly.
    sha2 = "b" * 40
    monkeypatch.setattr(os, "replace", MagicMock(side_effect=KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        auto_deliver.build_root(FakeHost(), sha2)  # type: ignore[arg-type]
    assert list(release_parent.glob(".*tmp*")) == []
    monkeypatch.undo()

    # espn_stall_watch.load_state recovers from null/array/corrupt shapes, and tg_send uses urllib in-process.
    corrupt_state = tmp_path / "stall.json"
    corrupt_state.write_text("null", encoding="utf-8")
    assert espn_stall_watch.load_state(corrupt_state) == {"episodes": {}, "pending": []}
    corrupt_state.write_text('{"episodes": [], "pending": "bad"}', encoding="utf-8")
    assert espn_stall_watch.load_state(corrupt_state) == {"episodes": {}, "pending": []}

    tg_env = tmp_path / "tg.env"
    tg_env.write_text("TELEGRAM_BOT_TOKEN=tok123\nTELEGRAM_CHAT_ID=456\n", encoding="utf-8")
    monkeypatch.setattr(espn_stall_watch, "TG_ENV", tg_env)
    seen_urls: list[str] = []

    class FakeResp:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return None

        def read(self):
            return b'{"ok": true}'

    monkeypatch.setattr(
        espn_stall_watch.urllib.request,
        "urlopen",
        lambda url, data=None, timeout=10: (seen_urls.append(url), FakeResp())[1],
    )
    assert espn_stall_watch.tg_send("hello") is True
    assert seen_urls == ["https://api.telegram.org/bottok123/sendMessage"]

    # Non-dict JSON and HTTPException return False without crashing main().
    import http.client

    class NullResp(FakeResp):
        def read(self):
            return b"null"

    monkeypatch.setattr(
        espn_stall_watch.urllib.request,
        "urlopen",
        lambda url, data=None, timeout=10: NullResp(),
    )
    assert espn_stall_watch.tg_send("hello") is False
    monkeypatch.setattr(
        espn_stall_watch.urllib.request,
        "urlopen",
        MagicMock(side_effect=http.client.BadStatusLine("bad")),
    )
    assert espn_stall_watch.tg_send("hello") is False


@pytest.mark.unit
def test_editions_store_corrupt_json_recovery_and_attempts_sqlite_close(
    tmp_path, monkeypatch
) -> None:
    ed_path = tmp_path / "editions.json"
    for bad_payload in (
        "null",
        "[]",
        json.dumps(
            {
                "version": editions_store.STATE_VERSION,
                "refreshed_at": "2026-12-06T00:00:00+00:00",
                "editions": ["not-a-dict"],
            }
        ),
        json.dumps(
            {
                "version": editions_store.STATE_VERSION,
                "refreshed_at": "2026-12-06T00:00:00+00:00",
                "editions": [
                    {
                        "slug": "eng.1",
                        "year": 2026,
                        "display_name": "2026",
                        "start": "2026-08-01",
                        "end": "2027-05-30",
                        "open": "false",
                    }
                ],
            }
        ),
    ):
        ed_path.write_text(bad_payload, encoding="utf-8")
        assert editions_store.load(ed_path) is None

    # AttemptJournal._db closes SQLite connection if PRAGMA synchronous fails.
    aj = attempts.AttemptJournal(tmp_path / "attempts.sqlite3")
    conn_closed = MagicMock()

    class BrokenAttemptConn:
        def execute(self, sql: str, *_a):
            if "PRAGMA synchronous" in sql:
                raise sqlite3.OperationalError("disk I/O error")
            return MagicMock()

        def close(self) -> None:
            conn_closed()

    monkeypatch.setattr(sqlite3, "connect", lambda *_a, **_kw: BrokenAttemptConn())
    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
        with aj._db():
            pass
    conn_closed.assert_called_once()


@pytest.mark.unit
def test_journal_utc_partition_bronze_shootout_and_wave_types_and_tz_hardening() -> None:
    # 1. journal_rows derives request_date AFTER converting non-UTC offset to UTC.
    entry = RequestLedgerEntry(
        requested_at="2026-09-26T00:30:00+02:00",
        url_fingerprint="fp1",
        endpoint=EndpointType.SUMMARY,
        host="site.web.api.espn.com",
        transport_origin="https://site.web.api.espn.com",
        lane="live",
        step=0,
        attempts=1,
        status=200,
        origin_attempts=(("https://site.web.api.espn.com", 200),),
        direct_bytes=100,
        proxy_bytes=0,
        content_encoding="gzip",
        latency_ms=25.0,
        disposition="success",
        error=None,
        raw_uri="s3://b/k",
        content_hash="a" * 64,
    )
    rows = journal.journal_rows([entry], run_id="r1", task_id="t1")
    assert rows[0]["request_date"] == date(2026, 9, 25)
    assert journal._literal(rows[0]["requested_at"], "timestamp(6)") == (
        "TIMESTAMP '2026-09-25 22:30:00.000000'"
    )
    with pytest.raises(TypeError):
        journal._literal(True, "integer")
    with pytest.raises(ValueError):
        journal._literal(float("nan"), "double")

    # 2. schedule_shootout handles None extra_json, rejects bool/negative/fractional/unicode-digits, accepts dict value.
    assert bronze_rows.schedule_shootout(SimpleNamespace(extra_json=None)) == (None, None)  # type: ignore[arg-type]
    unicode_sched = SimpleNamespace(
        extra_json=json.dumps(
            {
                "sides": {
                    "home": {"competitor": {"shootoutScore": "\u00b2"}},
                    "away": {"competitor": {"shootoutScore": "4"}},
                }
            }
        )
    )
    assert bronze_rows.schedule_shootout(unicode_sched) == (None, 4)  # type: ignore[arg-type]
    bool_sched = SimpleNamespace(
        extra_json=json.dumps(
            {
                "sides": {
                    "home": {"competitor": {"shootoutScore": True}},
                    "away": {"competitor": {"shootoutScore": -1}},
                }
            }
        )
    )
    assert bronze_rows.schedule_shootout(bool_sched) == (None, None)  # type: ignore[arg-type]
    dict_sched = SimpleNamespace(
        extra_json=json.dumps(
            {
                "sides": {
                    "home": {"competitor": {"shootoutScore": {"value": 4.0}}},
                    "away": {"competitor": {"shootoutScore": "5"}},
                }
            }
        )
    )
    assert bronze_rows.schedule_shootout(dict_sched) == (4, 5)  # type: ignore[arg-type]

    # 3. wave._header_scores rejects bool and negative scores.
    assert (
        wave._header_scores(
            json.dumps(
                {
                    "header": {
                        "competitions": [
                            {
                                "competitors": [
                                    {"homeAway": "home", "score": True},
                                    {"homeAway": "away", "score": 0},
                                ]
                            }
                        ]
                    }
                }
            ).encode()
        )
        is None
    )

    # 4. wave._downloaded_since handles naive vs aware fetched_at/planned_at cleanly.
    fake_client = SimpleNamespace(
        replay_json=lambda *_a, **_kw: SimpleNamespace(fetched_at="2026-12-06T01:00:00")
    )
    req = SimpleNamespace(url="https://site.web.api.espn.com/x", endpoint="summary", params={})
    assert (
        wave._downloaded_since(
            fake_client,
            req,
            datetime(2026, 12, 6, 0, 30, tzinfo=timezone.utc),
        )
        is not None
    )

    # 5. TournamentWork preserves EditionState.types through to_xcom / from_xcom / context().
    st_type = SeasonType(
        id=1,
        name="Regular Season",
        start_date=date(2026, 8, 1),
        end_date=date(2027, 5, 30),
        source_type_id=1,
        slug="regular-season",
    )
    tw_empty = wave.TournamentWork(
        slug="eng.1",
        season_year=2026,
        event_ids=(1,),
        espn_id=23,
        name="Premier League",
        display_name="2026-27",
        start=date(2026, 8, 1),
        end=date(2027, 5, 30),
        days=(date(2026, 9, 25),),
    )
    assert "types" not in tw_empty.to_xcom()

    tw_typed = wave.TournamentWork(
        slug="eng.1",
        season_year=2026,
        event_ids=(1,),
        espn_id=23,
        name="Premier League",
        display_name="2026-27",
        start=date(2026, 8, 1),
        end=date(2027, 5, 30),
        days=(date(2026, 9, 25),),
        types=(st_type,),
    )
    restored = wave.TournamentWork.from_xcom(tw_typed.to_xcom())
    assert restored.types == (st_type,)
    _, ctx_edition = restored.context()
    assert ctx_edition.types == (st_type,)


@pytest.mark.unit
def test_run_deep_cleanup_does_not_mask_primary_exception_and_sorts_mixed_retries(
    monkeypatch,
) -> None:
    class PrimaryDeepError(RuntimeError):
        pass

    fake_client = SimpleNamespace(
        ledger=(),
        before_attempt=None,
        sleep_fn=None,
        gate=SimpleNamespace(
            lane="history",
            purpose="deep",
            admission_check=None,
            sleep_fn=None,
            snapshot=lambda: {},
        ),
        flush=MagicMock(side_effect=RuntimeError("secondary flush error")),
        flush_attempts=MagicMock(side_effect=RuntimeError("secondary attempts error")),
    )
    monkeypatch.setattr(
        deep,
        "flush_journal",
        MagicMock(side_effect=RuntimeError("secondary journal error")),
    )
    fake_trino = SimpleNamespace(
        execute_query=MagicMock(side_effect=PrimaryDeepError("primary trino failure"))
    )
    fake_denom = SimpleNamespace(
        live_targets=lambda: ["eng.1"],
        targets=lambda: ["eng.1"],
        row=lambda _s: SimpleNamespace(current_season_year=2026),
    )
    with pytest.raises(PrimaryDeepError, match="primary trino failure"):
        deep.run_deep(
            client=fake_client,
            trino=fake_trino,
            conn=MagicMock(),
            denominator=fake_denom,
            run_id="r1",
            deadline=datetime.now(timezone.utc) + timedelta(minutes=2),
            stop_file=Path("/nonexistent/history.off"),
        )

    # Mixed None + naive + aware retry timestamps sort cleanly without TypeError.
    now_utc = datetime(2026, 12, 6, 6, 0, tzinfo=timezone.utc)
    full_depth = deep.Depth(
        "eng.1",
        2026,
        1500,
        "full",
        False,
        100,
        datetime(2026, 12, 5, tzinfo=timezone.utc),
        "[]",
    )
    monkeypatch.setattr(deep, "load_depths", lambda *_a: {("eng.1", 2026): full_depth})
    monkeypatch.setattr(
        deep,
        "load_retries_for_editions",
        lambda *_a: {
            ("eng.1", 2026): {
                100: None,
                101: datetime(2099, 1, 1, 0, 0),  # naive
                102: datetime(2099, 1, 2, 0, 0, tzinfo=timezone.utc),  # aware
            }
        },
    )
    saved_retries: list[int] = []
    monkeypatch.setattr(
        deep,
        "save_retries",
        lambda _c, updates, *_r: saved_retries.extend(int(u[2]) for u in updates),
    )
    monkeypatch.setattr(
        deep,
        "_fetch",
        MagicMock(side_effect=deep.EspnParseError("bad plays")),
    )
    monkeypatch.setattr(deep, "flush_journal", lambda *_a: 0)

    def query_side_effect(sql: str, params=None):
        if "AS is_debt" in sql:
            return [
                (0, "eng.1", 2026, 101, 1, 2, "pending", "captured"),
                (0, "eng.1", 2026, 102, 3, 4, "pending", "captured"),
                (0, "eng.1", 2026, 100, 5, 6, "pending", "captured"),
            ]
        return [(0,)]

    clean_client = SimpleNamespace(
        ledger=(),
        before_attempt=None,
        sleep_fn=None,
        gate=SimpleNamespace(
            lane="history",
            purpose="deep",
            admission_check=None,
            sleep_fn=None,
            snapshot=lambda: {},
        ),
        flush=lambda: None,
        flush_attempts=lambda *_a, **_kw: 0,
    )
    denom2 = SimpleNamespace(
        live_targets=lambda: ["eng.1"],
        targets=lambda: ["eng.1"],
        row=lambda _s: SimpleNamespace(current_season_year=2026),
    )
    out = deep.run_deep(
        client=clean_client,
        trino=SimpleNamespace(execute_query=query_side_effect),
        conn=MagicMock(),
        denominator=denom2,
        run_id="r2",
        deadline=now_utc + timedelta(minutes=10),
        stop_file=Path("/nonexistent/history.off"),
        now_fn=lambda: now_utc,
    )
    # Event 100 (retry=None) ran and failed; 101 & 102 (2099) sorted and skipped cleanly.
    assert saved_retries == [100]
    assert out["failed"] == 1


@pytest.mark.unit
def test_close_failures_propagate_on_clean_exit_and_suppress_when_unwinding(
    tmp_path, monkeypatch
) -> None:
    from tests.unit.dags.conftest import _install_airflow_stubs

    _install_airflow_stubs()
    from airflow.exceptions import AirflowException
    from deploy.espn.dags import dag_espn_current, dag_espn_history
    from scrapers.espn.raw_store import RawStoreError

    # 1. Clean exit: RawStoreError from client.close() MUST propagate out of run_history.
    monkeypatch.setattr(
        dag_espn_history,
        "_trino",
        lambda: SimpleNamespace(connection=MagicMock(), close=lambda: None),
    )
    monkeypatch.setattr(
        dag_espn_history,
        "_client",
        lambda: SimpleNamespace(
            close=MagicMock(side_effect=RawStoreError("ESPN raw write failed"))
        ),
    )
    monkeypatch.setattr(dag_espn_history, "_run_deep", lambda *_a, **_k: {"reason": "ok"})
    monkeypatch.setattr(history, "history_stopped", lambda _p: False)
    monkeypatch.setattr(
        history,
        "run_history",
        lambda **_kw: SimpleNamespace(as_dict=lambda: {"reason": "done", "matches": 1}),
    )
    with pytest.raises(RawStoreError, match="ESPN raw write failed"):
        dag_espn_history.run_history(
            dag_run=SimpleNamespace(start_date=datetime(2026, 12, 6, tzinfo=timezone.utc)),
            run_id="r1",
        )

    # 2. Active exception: close failure is suppressed so primary error propagates.
    try:
        raise ValueError("primary failure")
    except ValueError:
        dag_espn_current._close_resource(
            SimpleNamespace(close=MagicMock(side_effect=RuntimeError("close boom")))
        )

    # 3. Red wave_summary still raises red AirflowException even when both write_wave_log and trino.close() fail.
    monkeypatch.setattr(
        dag_espn_current,
        "_trino",
        lambda: SimpleNamespace(
            connection=MagicMock(),
            close=MagicMock(side_effect=RuntimeError("trino close boom")),
        ),
    )
    monkeypatch.setattr(
        "scrapers.espn.wave_log.write_wave_log",
        MagicMock(side_effect=RuntimeError("trino log boom")),
    )
    ti = SimpleNamespace(xcom_pull=lambda **_kw: None)
    plan_inst = SimpleNamespace(task_id="plan_wave", state="failed", map_index=-1)
    dag_run = SimpleNamespace(
        start_date=datetime(2026, 12, 6, tzinfo=timezone.utc),
        get_task_instances=lambda: [plan_inst],
        conf={},
    )
    with pytest.raises(AirflowException, match="ESPN wave red"):
        dag_espn_current.wave_summary(dag_run=dag_run, ti=ti, run_id="r-red")

    # 4. Clean exit on EspnHttpClient.close() propagates session.close() failure.
    store = EspnRawStore(fs.LocalFileSystem(), str(tmp_path / "raw"))
    gate = gate_mod.TransportGate(lane="live", state_path=tmp_path / "gate.json")
    client = EspnHttpClient(gate=gate, raw_store=store)
    client.session.close = MagicMock(side_effect=RuntimeError("session close boom"))  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="session close boom"):
        client.close()
