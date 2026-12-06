"""Wave 2A contract-preserving runtime hardening tests for ClubElo Bronze (#2557)."""

from __future__ import annotations

import base64
from contextlib import nullcontext
import csv
from datetime import date, datetime, timedelta, timezone
import gzip
import importlib
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

from lxml import html as lxml_html
import pandas as pd
import pytest

from scrapers.clubelo import daily, history, history_coverage, parse, watch
from scrapers.clubelo.parse import LayoutChanged
from scrapers.clubelo.transport import ClubEloBlocked, ClubEloTransport
from tests.unit.scrapers.clubelo_fakes import (
     FakeResponse,
    FakeSession,
    MemoryStore,
    fixture_html,
    fixture_response,
    no_sleep,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
ARCHIVE_SCRIPT = REPO_ROOT / "scripts" / "clubelo_freeze_archive.py"


def _load_archive():
    spec = importlib.util.spec_from_file_location("clubelo_freeze_archive_w2a", ARCHIVE_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# W2A-1: history flush safety on ClubEloBlocked & BaseException
# ---------------------------------------------------------------------------


def test_run_history_flush_failure_does_not_mask_block_alert():
    _, slugs = parse.parse_ranking_slugs(fixture_html("Ranking.html.gz"))
    first_slug, blocked_slug = slugs[0], slugs[1]
    closed_manifest = [
        {
            "slug": s,
            "status": "done",
            "fetched_at": datetime(2026, 9, 24, 10, 0),
            "_ingested_at": datetime(2026, 9, 24, 10, 0),
        }
        for s in slugs[2:]
    ]
    answers = {
        "/Ranking": fixture_response("Ranking.html.gz"),
        f"/{first_slug}": FakeResponse(302, b"", {"location": "/"}),
        f"/{blocked_slug}": FakeResponse(429, b"rate limited", {}),
    }
    session = FakeSession(answers)
    transport = ClubEloTransport(session, min_interval=0, retry_pause=0, sleep=no_sleep)
    store = MemoryStore(closed_manifest)
    original_append = store.append

    def failing_manifest_append(table: str, rows):
        if table == history.MANIFEST_TABLE:
            raise RuntimeError("S3 catalog timeout during flush")
        original_append(table, rows)

    store.append = failing_manifest_append
    alerts: list[str] = []
    result = history.run_history(transport, store, batch_size=10, notifier=alerts.append)
    assert result["blocked"] and "429" in result["blocked"]
    assert result["error"] and "S3 catalog timeout during flush" in result["error"]
    assert len(alerts) == 1 and "блокирует" in alerts[0]
    assert history.exit_code(result) == 1


def test_run_history_keyboard_interrupt_skips_flush_and_propagates():
    _, slugs = parse.parse_ranking_slugs(fixture_html("Ranking.html.gz"))
    closed_manifest = [
        {
            "slug": s,
            "status": "done",
            "fetched_at": datetime(2026, 9, 24, 10, 0),
            "_ingested_at": datetime(2026, 9, 24, 10, 0),
        }
        for s in slugs[1:]
    ]

    class InterruptSession(FakeSession):
        def get(self, url, **kwargs):
            if not url.endswith("/Ranking"):
                raise KeyboardInterrupt("sigint")
            return super().get(url, **kwargs)

    session = InterruptSession({"/Ranking": fixture_response("Ranking.html.gz")})
    transport = ClubEloTransport(session, min_interval=0, retry_pause=0, sleep=no_sleep)
    store = MemoryStore(closed_manifest)
    flush_spy = Mock(wraps=store.append)
    store.append = flush_spy
    with pytest.raises(KeyboardInterrupt, match="sigint"):
        history.run_history(transport, store, batch_size=10)
    # Only /Ranking raw page was written before the loop; batch flush was skipped.
    assert [c.args[0] for c in flush_spy.call_args_list] == [history.RAW_TABLE]


def test_collect_new_slugs_preserves_block_and_keyboard_interrupt():
    answers = {
        "/ok": FakeResponse(302, b"", {"location": "/"}),
        "/blocked": FakeResponse(403, b"forbidden", {}),
    }
    transport = ClubEloTransport(FakeSession(answers), min_interval=0, retry_pause=0, sleep=no_sleep)
    store = MemoryStore()
    store.append = Mock(side_effect=RuntimeError("S3 write failed"))
    run = history._Run(transport, store, "batch-1")
    with pytest.raises(ClubEloBlocked, match="403"):
        history.collect_new_slugs(run, ["ok", "blocked"], limit=2)
    assert "S3 write failed" in (run.result["error"] or "")

    class InterruptTransport:
        wire_bytes = 0
        requests = 0

        def get(self, _path):
            raise KeyboardInterrupt("stop")

    store2 = MemoryStore()
    store2.append = Mock()
    run2 = history._Run(InterruptTransport(), store2, "batch-2")
    with pytest.raises(KeyboardInterrupt, match="stop"):
        history.collect_new_slugs(run2, ["club1"], limit=1)
    store2.append.assert_not_called()


# ---------------------------------------------------------------------------
# W2A-2: closed_from_manifest & known_slugs null/NaT/type resilience
# ---------------------------------------------------------------------------


def test_closed_from_manifest_ranks_null_and_nat_last_and_ignores_bad_slugs():
    t1 = datetime(2026, 9, 24, 10, 0)
    t2_aware = datetime(2026, 9, 24, 13, 0, tzinfo=timezone(timedelta(hours=2)))  # 11:00 UTC
    rows = [
        {"slug": "alpha", "status": "done", "_ingested_at": pd.NaT, "fetched_at": pd.NaT},
        {"slug": "alpha", "status": "failed", "_ingested_at": pd.Timestamp(t1), "fetched_at": pd.Timestamp(t1)},
        {"slug": "beta", "status": "failed", "_ingested_at": None, "fetched_at": None},
        {"slug": "beta", "status": "done", "_ingested_at": t1, "fetched_at": t1},
        {"slug": "gamma", "status": "failed", "_ingested_at": t1, "fetched_at": t1},
        {"slug": "gamma", "status": "no_page", "_ingested_at": t2_aware, "fetched_at": t2_aware},
        {"slug": "delta", "status": "failed", "_ingested_at": pd.NA, "fetched_at": pd.NA},
        {"slug": "delta", "status": "done", "_ingested_at": t1, "fetched_at": t1},
        {
            "slug": "epsilon",
            "status": "done",
            "_ingested_at": "0001-01-01T00:00:00+02:00",
            "fetched_at": "0001-01-01T00:00:00+02:00",
        },
        {"slug": "epsilon", "status": "failed", "_ingested_at": t1, "fetched_at": t1},
        {"slug": None, "status": "done", "_ingested_at": t1, "fetched_at": t1},
        {"slug": "", "status": "done", "_ingested_at": t1, "fetched_at": t1},
        {"slug": float("nan"), "status": "done", "_ingested_at": t1, "fetched_at": t1},
    ]
    assert history.closed_from_manifest(rows) == {"beta", "gamma", "delta"}


def test_known_slugs_filters_null_and_empty_values():
    writer = MagicMock()
    writer.catalog = "iceberg"
    writer._get_trino_manager.return_value.execute_query.return_value = [
        ("Arsenal",),
        (None,),
        ("",),
        (float("nan"),),
        ("Liverpool",),
    ]
    store = history.IcebergHistoryStore(writer)
    assert store.known_slugs() == {"Arsenal", "Liverpool"}


# ---------------------------------------------------------------------------
# W2A-3: Trino socket lifecycle across daily, history & freeze_archive
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("store_cls", [daily.IcebergDailyStore, history.IcebergHistoryStore])
def test_store_close_respects_writer_ownership(monkeypatch, store_cls):
    owned_manager = Mock()
    owned_writer = SimpleNamespace(_trino_manager=owned_manager)
    monkeypatch.setattr("scrapers.clubelo.trino_client.ClubEloIcebergWriter", lambda: owned_writer)

    owned_store = store_cls()
    owned_store.close()
    owned_manager.close.assert_called_once_with()

    injected_manager = Mock()
    injected_writer = SimpleNamespace(_trino_manager=injected_manager)
    injected_store = store_cls(writer=injected_writer)
    injected_store.close()
    injected_manager.close.assert_not_called()


def test_daily_run_default_closes_both_stores_on_clean_and_error_paths(monkeypatch):
    import requests

    daily_store = Mock()
    hist_store = Mock()
    monkeypatch.setattr(daily, "IcebergDailyStore", lambda: daily_store)
    monkeypatch.setattr(history, "IcebergHistoryStore", lambda: hist_store)
    monkeypatch.setattr(requests, "Session", lambda: nullcontext(MagicMock()))
    monkeypatch.setattr(daily, "ClubEloTransport", lambda session: nullcontext(MagicMock()))
    monkeypatch.setattr(daily, "run_daily", lambda *_a, **_kw: {"written": True})

    assert daily.run_default() == {"written": True}
    hist_store.close.assert_called_once_with()
    daily_store.close.assert_called_once_with()

    # If history_store.close() fails on clean exit (even inside an outer except handler),
    # daily_store.close() still runs and the close error propagates.
    daily_store.reset_mock()
    hist_store.reset_mock()
    hist_store.close.side_effect = RuntimeError("hist close boom")
    try:
        raise KeyError("outer")
    except KeyError:
        with pytest.raises(RuntimeError, match="hist close boom"):
            daily.run_default()
    daily_store.close.assert_called_once_with()

    # Even if history_store.close() raises BaseException, daily_store.close() still runs.
    daily_store.reset_mock()
    hist_store.reset_mock()
    hist_store.close.side_effect = KeyboardInterrupt("stop during close")
    with pytest.raises(KeyboardInterrupt, match="stop during close"):
        daily.run_default()
    daily_store.close.assert_called_once_with()

    # If run_daily raises AND close raises, primary error is never masked.
    daily_store.reset_mock()
    hist_store.reset_mock()
    daily_store.close.side_effect = RuntimeError("secondary close error")
    hist_store.close.side_effect = RuntimeError("secondary hist close error")
    monkeypatch.setattr(daily, "run_daily", Mock(side_effect=ValueError("primary failure")))
    with pytest.raises(ValueError, match="primary failure"):
        daily.run_default()
    hist_store.close.assert_called_once_with()
    daily_store.close.assert_called_once_with()


def test_history_run_default_closes_store_and_preserves_primary_exception(monkeypatch):
    import requests

    hist_store = Mock()
    monkeypatch.setattr(history, "IcebergHistoryStore", lambda: hist_store)
    monkeypatch.setattr(requests, "Session", lambda: nullcontext(MagicMock()))
    monkeypatch.setattr(history, "ClubEloTransport", lambda session, **kw: nullcontext(MagicMock()))
    monkeypatch.setattr(history, "run_history", lambda *_a, **_kw: {"pages_ok": 1})

    assert history.run_default() == {"pages_ok": 1}
    hist_store.close.assert_called_once_with()

    # Clean exit inside an enclosing except handler still propagates close() errors.
    hist_store.reset_mock()
    hist_store.close.side_effect = RuntimeError("clean close boom")
    try:
        raise KeyError("outer")
    except KeyError:
        with pytest.raises(RuntimeError, match="clean close boom"):
            history.run_default()

    hist_store.reset_mock()
    hist_store.close.side_effect = RuntimeError("secondary close failure")
    monkeypatch.setattr(history, "run_history", Mock(side_effect=ValueError("primary history failure")))
    with pytest.raises(ValueError, match="primary history failure"):
        history.run_default()
    hist_store.close.assert_called_once_with()


def test_freeze_archive_closes_connection_without_closing_cursor(monkeypatch):
    mod = _load_archive()
    closed = []

    class _Cursor:
        def __init__(self):
            self._last = ""

        def execute(self, sql):
            self._last = sql

        def fetchall(self):
            if "clubelo_api_snapshot_archive" in self._last:
                return [(54010, 88, "2025-07-13", "2026-08-31", 694, 583, 613.8)]
            return [(10, datetime(2026, 9, 24, 19, 0))]

        def close(self):
            raise AssertionError("cursor.close() must not be called")

    class _Conn:
        def cursor(self):
            return _Cursor()

        def close(self):
            closed.append(True)

    monkeypatch.setattr(mod, "_connect", _Conn)
    assert mod.main(["verify"]) == 0
    assert closed == [True]


# ---------------------------------------------------------------------------
# W2A-4 & W2A-5: DAG env quoting, strict bool gates, validate_data hardening
# ---------------------------------------------------------------------------


@pytest.fixture
def _airflow_stubs():
    # Standalone invocations of this scraper suite do not collect tests/unit/dags,
    # whose conftest installs host-side Airflow stubs. Install at execution time
    # (never at module top-level) so collection-time _has_airflow() stays clean.
    from tests.unit.dags.conftest import _install_airflow_stubs

    _install_airflow_stubs()


def test_gates_require_exact_bool_true_for_run_history(_airflow_stubs):
    import utils.clubelo_tasks as ct

    monday = datetime(2026, 10, 12, 0, 30, tzinfo=timezone.utc)
    sched_run = SimpleNamespace(run_type="scheduled")
    for non_true in ("false", "true", "0", 1, ["x"], None):
        assert ct.gate_history(params={"run_history": non_true}) is False
        assert ct.gate_daily(params={"run_history": non_true}) is True
        assert (
            ct.gate_watch(
                params={"run_history": non_true},
                data_interval_end=monday,
                dag_run=sched_run,
            )
            is True
        )
    assert ct.gate_history(params={"run_history": True}) is True
    assert ct.gate_daily(params={"run_history": True}) is False
    assert ct.gate_watch(params={"run_history": True}, data_interval_end=monday, dag_run=sched_run) is False


@pytest.mark.parametrize("bad_json", ["[]", '"just a string"', "123", "null"])
def test_validate_data_rejects_non_object_json(_airflow_stubs, tmp_path, bad_json):
    from airflow.exceptions import AirflowException
    import utils.clubelo_tasks as ct

    p = tmp_path / "daily.json"
    p.write_text(bad_json, encoding="utf-8")
    with pytest.raises(AirflowException, match="Expected JSON object"):
        ct.validate_data(str(p), dag_run=SimpleNamespace(start_date=datetime(2026, 9, 25, 9, 30, tzinfo=timezone.utc)))


def test_validate_data_handles_aware_fetched_at_and_rejects_non_int_rows(_airflow_stubs, tmp_path):
    from airflow.exceptions import AirflowException
    import utils.clubelo_tasks as ct

    start = datetime(2026, 9, 25, 9, 30, tzinfo=timezone.utc)
    p = tmp_path / "daily.json"
    # +03:00 at 12:30:05 == 09:30:05 UTC (> 09:30:00 UTC) -> fresh!
    good = {
        "rating_date": "2026-09-25",
        "fetched_at": "2026-09-25T12:30:05+03:00",
        "rows": 1741,
        "written": True,
        "check": None,
        "error": None,
        "blocked": None,
    }
    p.write_text(json.dumps(good), encoding="utf-8")
    assert ct.validate_data(str(p), dag_run=SimpleNamespace(start_date=start))["status"] == "success"

    # Boundary timezone offset causing OverflowError in astimezone(UTC) fails as AirflowException.
    overflow_payload = dict(good, fetched_at="0001-01-01T00:00:00+02:00")
    p.write_text(json.dumps(overflow_payload), encoding="utf-8")
    with pytest.raises(AirflowException, match="fetched_at is not a timestamp"):
        ct.validate_data(str(p), dag_run=SimpleNamespace(start_date=start))

    for bad_rows in (True, 1741.0, "1741"):
        bad = dict(good, rows=bad_rows)
        p.write_text(json.dumps(bad), encoding="utf-8")
        with pytest.raises(AirflowException, match="rows"):
            ct.validate_data(str(p), dag_run=SimpleNamespace(start_date=start))

    # NaN / Infinity written by a non-strict writer must never bypass completeness.
    p.write_text(
        '{"rating_date":"2026-09-25","fetched_at":"2026-09-25T09:30:05","rows":NaN,"written":true}',
        encoding="utf-8",
    )
    with pytest.raises(AirflowException, match="rows"):
        ct.validate_data(str(p), dag_run=SimpleNamespace(start_date=start))


# ---------------------------------------------------------------------------
# W2A-6: atomic --output JSON writing & CLI bounds in run_clubelo_scraper.py
# ---------------------------------------------------------------------------


def test_runner_atomic_write_preserves_existing_file_on_failure_and_validates_batch_size(tmp_path, monkeypatch):
    runner = importlib.import_module("dags.scripts.run_clubelo_scraper")
    target = tmp_path / "out.json"
    target.write_text('{"previous": true}', encoding="utf-8")

    with pytest.raises(ValueError):
        runner._write_json_atomic(str(target), {"bad": float("nan")})
    assert json.loads(target.read_text(encoding="utf-8")) == {"previous": True}
    assert list(tmp_path.iterdir()) == [target]

    monkeypatch.setattr(
        sys,
        "argv",
        ["run_clubelo_scraper.py", "--mode", "history", "--batch-size", "0", "--output", str(target)],
    )
    with pytest.raises(SystemExit) as exc:
        runner.main()
    assert exc.value.code == 2

    # Unwritable directory output in daily mode turns exit code red (1).
    stub = MagicMock()
    stub.run_default.return_value = {
        "rating_date": "2026-09-25",
        "fetched_at": "2026-09-25T09:30:05",
        "rows": 1741,
        "written": True,
        "check": None,
        "error": None,
        "blocked": None,
        "history_new_failed": 0,
    }
    stub.exit_code.return_value = 0
    monkeypatch.setattr(sys, "argv", ["run_clubelo_scraper.py", "--mode", "daily", "--output", str(tmp_path)])
    with patch.dict(sys.modules, {"scrapers.clubelo.daily": stub}):
        assert runner.main() == 1


# ---------------------------------------------------------------------------
# W2A-7: history_coverage datetime rejection, bounded gunzip, scoped CSV limit
# ---------------------------------------------------------------------------


def test_history_coverage_rejects_datetime_anchor_and_oversized_gzip(monkeypatch):
    trino_dt = Mock(execute_query=Mock(return_value=[(datetime(2026, 10, 1, 12, 0),)]))
    report_dt = history_coverage.read_report(trino_dt, today=date(2026, 10, 2))
    assert report_dt["status"] == "unavailable"
    assert trino_dt.execute_query.call_count == 1  # never interpolated datetime into SQL

    monkeypatch.setattr(history_coverage, "MAX_RANKING_HTML_BYTES", 64)
    big_gz = base64.b64encode(gzip.compress(b"x" * 256)).decode("ascii")
    sha = "a" * 64
    trino_big = Mock(execute_query=Mock(side_effect=[[("2026-10-01",)], [(big_gz, sha)]]))
    report_big = history_coverage.read_report(trino_big, today=date(2026, 10, 2))
    assert report_big["status"] == "unavailable"
    assert report_big["reason"] == "очередь не читается: ValueError"


def test_cli_trino_scopes_and_restores_csv_field_size_limit(monkeypatch):
    original = csv.field_size_limit(131072)
    try:
        cli = history_coverage.CliTrino("trino-ro.sh")
        assert csv.field_size_limit() == 131072
        monkeypatch.setattr(
            "scrapers.clubelo.history_coverage.subprocess.run",
            lambda *_a, **_kw: Mock(returncode=0, stdout='"' + ("b" * 140_000) + '"\n'),
        )
        rows = cli.execute_query("SELECT 1")
        assert len(rows[0][0]) == 140_000
        assert csv.field_size_limit() == 131072
    finally:
        csv.field_size_limit(original)


# ---------------------------------------------------------------------------
# W2A-8 & W2A-9: parser & watch fail-closed edge cases
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_html", ["", "   ", "<!-- comment only -->", "<h1>\x00</h1>"])
def test_parsers_convert_empty_or_malformed_documents_to_layout_changed(bad_html):
    with pytest.raises(LayoutChanged):
        parse.parse_club_page(bad_html, "Arsenal")
    with pytest.raises(LayoutChanged):
        watch.parse_fixtures(bad_html.encode("utf-8"))


def test_parse_numeric_bounds_newlines_and_comments_fail_closed():
    for bad_int in ("10.0", "2147483648", "-2147483649", "123\n"):
        with pytest.raises(LayoutChanged):
            parse._integer(bad_int, "rank")
    for bad_num in ("9" * 400, "12.5\n"):
        with pytest.raises(LayoutChanged):
            parse._number(bad_num, "elo")
    with pytest.raises(LayoutChanged):
        parse._value_sigma(("9" * 400) + " ±10", "delta")

    el = lxml_html.fromstring('<td><!-- secret comment -->Clausura<span class="max640">x</span>Champion</td>')
    assert parse._wide_text(el) == "Clausura Champion"


def test_parse_vega_rejects_non_string_fields():
    bad_ranking = 'var vegaJson = {"datasets": {"d": [{"Name": ["Arsenal"], "FedURL": "ENG", "Elo": 1900.0}]}}'
    with pytest.raises(LayoutChanged, match="Name/FedURL"):
        parse._vega_ranking(bad_ranking)

    bad_points = (
        'var vegaJson = {"datasets": {"d": '
        '[{"Date": 20260922, "Elo": 1900.0, "Golo": 1.5, "segment_id": 1}]}}'
    )
    with pytest.raises(LayoutChanged, match="Date is not a string"):
        parse._vega_points(bad_points)


def test_watch_rejects_boolean_version_and_cleans_fd_on_fdopen_error(tmp_path, monkeypatch):
    state_path = tmp_path / "watch.json"
    state_path.write_text('{"version": true, "observed": {}, "notified": {}}', encoding="utf-8")
    with pytest.raises(ValueError, match="unsupported format"):
        watch._load(state_path)

    closed_fds = []
    real_close = watch.os.close

    def tracking_close(fd):
        closed_fds.append(fd)
        return real_close(fd)

    monkeypatch.setattr(watch.os, "close", tracking_close)
    monkeypatch.setattr(watch.os, "fdopen", Mock(side_effect=OSError("fdopen failed")))
    target = tmp_path / "save.json"
    with pytest.raises(OSError, match="fdopen failed"):
        watch._save(target, {"version": 1, "observed": {}, "notified": {}})
    assert len(closed_fds) == 1
    assert not target.exists()
    assert list(tmp_path.iterdir()) == [state_path]


# ---------------------------------------------------------------------------
# W2A-10: parameter validation, HTML escaping in notify, freeze_archive guards
# ---------------------------------------------------------------------------


def test_parameter_bounds_reject_booleans_and_negatives():
    with pytest.raises(ValueError, match="batch_size"):
        history.run_history(MagicMock(), MemoryStore(), batch_size=True)
    with pytest.raises(ValueError, match="batch_size"):
        history.run_default(batch_size=True)
    with pytest.raises(ValueError, match="min_interval"):
        history.run_default(min_interval=True)
    with pytest.raises(ValueError, match="limit"):
        history.collect_new_slugs(MagicMock(), [], limit=-1)
    with pytest.raises(ValueError, match="limit"):
        history.collect_new_slugs(MagicMock(), [], limit=True)

    for kwargs in (
        {"results_retries": -1},
        {"results_retries": True},
        {"results_retry_pause": -0.1},
        {"results_retry_pause": float("nan")},
        {"results_retry_pause": True},
        {"new_slugs_limit": -1},
        {"new_slugs_limit": True},
    ):
        with pytest.raises(ValueError):
            daily.run_daily(MagicMock(), MagicMock(), MagicMock(), **kwargs)


def test_history_notify_escapes_html_entities():
    sent = []
    fake_alerts = SimpleNamespace(send_telegram_message=lambda msg, level="info": sent.append((msg, level)))
    with patch.dict(sys.modules, {"utils.alerts": fake_alerts}):
        history.notify("Blocked: <title>403 & Forbidden</title>")
    assert sent == [("Blocked: &lt;title&gt;403 &amp; Forbidden&lt;/title&gt;", "error")]


def test_freeze_archive_literals_and_sha256sums_guards(tmp_path):
    mod = _load_archive()
    for bad_float in (float("nan"), float("inf"), -float("inf")):
        with pytest.raises(ValueError, match="non-finite"):
            mod._lit(bad_float)

    aware = datetime(2026, 9, 24, 22, 0, 0, 123456, tzinfo=timezone(timedelta(hours=3)))
    assert mod._lit(aware) == "TIMESTAMP '2026-09-24 19:00:00.123456'"

    nan_csv = tmp_path / "2025-07-13.csv"
    nan_csv.write_text("Rank,Club,Country,Level,Elo,From,To\n1,A,ENG,1,NaN,2025-05-01,\n", encoding="utf-8")
    with pytest.raises(ValueError, match="non-finite Elo"):
        mod.parse_csv_file(nan_csv, datetime(2026, 9, 24, 19, 0))

    # Malformed SHA256SUMS returns an error string instead of raising ValueError on unpack.
    day = date(2025, 7, 13)
    cache = tmp_path / "cache"
    cache.mkdir()
    for i in range(88):
        d = day + timedelta(days=i) if i < 87 else date(2026, 8, 31)
        (cache / f"{d.isoformat()}.csv").write_text(
            "Rank,Club,Country,Level,Elo,From,To\n1,A,ENG,1,1500.0,2025-05-01,\n",
            encoding="utf-8",
        )
    files = sorted(cache.glob("*.csv"))
    (cache / "SHA256SUMS").write_text("corrupt_single_token_line\n", encoding="utf-8")
    err = mod.check_snapshot_files(files, cache)
    assert err is not None and "SHA256SUMS malformed line" in err
