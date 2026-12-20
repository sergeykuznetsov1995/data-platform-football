"""ClubElo history run (#1462): fixtures over a fake HTTP, store in memory.

The /Ranking fixture queues 498 slugs; the manifest pre-closes all of them but
the clubs under test, which also proves the resume rule (pending = queue minus
slugs whose last manifest row is done/no_page).
"""

from __future__ import annotations

import gzip
from datetime import date, datetime
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from scrapers.clubelo import history
from scrapers.clubelo.parse import parse_ranking_slugs
from scrapers.clubelo.transport import ClubEloTransport
from tests.unit.scrapers.clubelo_fakes import (
    FakeResponse,
    FakeSession,
    MemoryStore,
    fixture_html,
    fixture_response,
    gzip_response,
    network_error,
    no_sleep,
    redirect_response,
)

CLUBS = ["Arsenal", "santos-fc_2", "riverplate", "lsapi-4199"]  # /Ranking order
QUEUE = parse_ranking_slugs(fixture_html("Ranking.html.gz"))[1]
T0 = datetime(2026, 9, 24, 12, 0, 0)


def _closed_except(open_slugs, status="done"):
    return [
        {"slug": s, "status": status, "fetched_at": T0, "_ingested_at": T0}
        for s in QUEUE if s not in open_slugs
    ]


def _answers(**extra):
    answers = {"/Ranking": fixture_response("Ranking.html.gz")}
    for slug in CLUBS:
        answers[f"/{slug}"] = fixture_response(f"club_{slug}.html.gz")
    answers.update(extra)
    return answers


def _run(answers, open_slugs, batch_size=200, notifier=None):
    session = FakeSession(answers)
    transport = ClubEloTransport(session, min_interval=0, retry_pause=0, sleep=no_sleep)
    store = MemoryStore(_closed_except(open_slugs))
    sent = []
    result = history.run_history(
        transport, store, batch_size=batch_size,
        notifier=notifier or sent.append, batch_id="test-batch",
    )
    return result, store, session, sent


def _manifest_new(store):
    return [r for r in store.rows(history.MANIFEST_TABLE) if r.get("_batch_id") == "test-batch"]


def test_four_fixture_clubs_complete_run():
    result, store, session, sent = _run(_answers(), CLUBS)
    assert result["rating_date"] == "2026-09-22"
    assert (result["queue"], result["pending_before"], result["pending_after"]) == (498, 4, 0)
    assert result["queue_slugs"] == QUEUE
    assert (result["pages_ok"], result["pages_failed"], result["no_page"]) == (4, 0, 0)
    assert result["redirects"] == 0 and result["date_mismatch"] == 0
    assert result["requests"] == 5
    assert result["wire_bytes"] == 88609 + sum(
        len(session.answers[f"/{c}"].raw.wire) for c in CLUBS)
    assert history.exit_code(result) == 0 and sent == []

    points = store.rows(history.POINT_TABLE)
    by_slug = {s: [p for p in points if p["slug"] == s] for s in CLUBS}
    assert {s: len(v) for s, v in by_slug.items()} == {
        "riverplate": 205, "Arsenal": 220, "lsapi-4199": 30, "santos-fc_2": 216}
    river = by_slug["riverplate"]
    assert (river[0]["point_date"], river[-1]["point_date"]) == (date(2022, 9, 24), date(2026, 9, 12))
    assert all(p["captured_rating_date"] == date(2026, 9, 22) for p in points)
    assert {p["model_version"] for p in points} == {"web-2026"}
    assert len(store.rows(history.MATCH_TABLE)) == 64

    manifest = {r["slug"]: r for r in _manifest_new(store)}
    assert set(manifest) == set(CLUBS)
    rp = manifest["riverplate"]
    assert (rp["status"], rp["points"], rp["first_point"], rp["last_point"]) == (
        "done", 205, date(2022, 9, 24), date(2026, 9, 12))
    assert (rp["elo"], rp["elo_best"], rp["elo_best_reached_on"]) == (1732, 1866, date(1986, 7, 24))


def test_raw_first_every_page_stored_gzipped_before_parse_tables():
    result, store, _, _ = _run(_answers(), CLUBS)
    raw = store.rows(history.RAW_TABLE)
    assert [r["page"] for r in raw] == ["/Ranking"] + [f"/{c}" for c in CLUBS]
    river = raw[3]
    assert gzip.decompress(river["body"]) == fixture_html("club_riverplate.html.gz").encode("utf-8")
    assert river["wire_bytes"] == 48980 and river["gzip_by"] == "wire"
    assert river["rating_date"] == date(2026, 9, 22)
    # order of commits: Ranking raw, then per batch raw → points → matches → manifest
    assert store.appends == ["clubelo_raw_page", "clubelo_raw_page", "clubelo_club_elo_point",
                             "clubelo_club_match", "clubelo_history_manifest"]
    assert set(history.SCHEMAS[history.RAW_TABLE].names) >= set(raw[0])


def test_rows_fit_their_schemas():
    _, store, _, _ = _run(_answers(), CLUBS)
    for table in history.WRITE_ORDER:
        rows = [r for r in store.rows(table) if r.get("_batch_id") == "test-batch"]
        pa.Table.from_pylist(rows, schema=history.SCHEMAS[table])  # raises on a type mismatch


def test_new_prior_is_stored_as_null_with_raw_and_done_manifest():
    html = fixture_html("club_riverplate.html.gz").replace(
        '55<span class="min961"> ±80</span>', "NEW", 1)
    result, store, session, sent = _run(
        _answers(**{"/riverplate": gzip_response(html)}), ["riverplate"])
    assert (result["pages_ok"], result["pages_failed"], result["pending_after"]) == (1, 0, 0)
    assert history.exit_code(result) == 0 and sent == []
    assert [call["path"] for call in session.calls] == ["/Ranking", "/riverplate"]
    raw = next(row for row in store.rows(history.RAW_TABLE) if row["page"] == "/riverplate")
    assert gzip.decompress(raw["body"]).decode("utf-8") == html
    matches = store.rows(history.MATCH_TABLE)
    assert len(matches) == 16
    first = matches[0]
    assert (first["prior_delta"], first["prior_delta_sigma"]) == (None, None)
    arrow = pa.Table.from_pylist(matches, schema=history.SCHEMAS[history.MATCH_TABLE])
    assert arrow.column("prior_delta")[0].as_py() is None
    assert arrow.column("prior_delta_sigma")[0].as_py() is None
    manifest = _manifest_new(store)
    assert len(manifest) == 1
    assert (manifest[0]["slug"], manifest[0]["status"], manifest[0]["matches"]) == (
        "riverplate", "done", 16)
    assert {(row["slug"], row["_batch_id"]) for row in matches} == {
        (manifest[0]["slug"], manifest[0]["_batch_id"])}
    assert store.appends == [history.RAW_TABLE, history.RAW_TABLE, history.POINT_TABLE,
                             history.MATCH_TABLE, history.MANIFEST_TABLE]


def test_302_is_no_page_and_counted_as_redirect():
    result, store, _, _ = _run(_answers(**{"/Arsenal": redirect_response()}), CLUBS)
    manifest = {r["slug"]: r for r in _manifest_new(store)}
    assert manifest["Arsenal"]["status"] == "no_page"
    assert manifest["Arsenal"]["http_status"] == 302
    assert (result["no_page"], result["redirects"], result["pages_ok"]) == (1, 1, 3)
    assert result["pending_after"] == 0
    # 0 unexpected redirects is part of «сдано»: a redirect keeps the run red
    assert history.exit_code(result) == 1


def test_403_stops_the_run_alerts_and_exits_non_zero():
    answers = _answers(**{"/riverplate": FakeResponse(403, b"forbidden")})
    result, store, session, sent = _run(answers, CLUBS)
    assert result["blocked"] and "403" in result["blocked"]
    assert result["queue_slugs"] == QUEUE
    assert len(sent) == 1 and "блокирует" in sent[0]
    # pages before the block are committed; nothing after riverplate is requested
    assert [c["path"] for c in session.calls] == ["/Ranking", "/Arsenal", "/santos-fc_2", "/riverplate"]
    assert [r["slug"] for r in _manifest_new(store)] == ["Arsenal", "santos-fc_2"]
    assert result["pending_after"] == 2
    assert history.exit_code(result) == 1


def test_failed_page_makes_a_partial_batch_red_and_resumable():
    answers = _answers(**{"/lsapi-4199": [network_error()] * 3})
    result, store, _, _ = _run(answers, CLUBS)
    assert (result["pages_ok"], result["pages_failed"], result["pending_after"]) == (3, 1, 1)
    assert result["failed_slugs"][0].startswith("lsapi-4199: ")
    manifest = {r["slug"]: r for r in _manifest_new(store)}
    assert manifest["lsapi-4199"]["status"] == "failed"
    assert history.exit_code(result) == 1
    # next run: only the failed slug is pending
    assert history.closed_from_manifest(store.rows(history.MANIFEST_TABLE)) == set(QUEUE) - {"lsapi-4199"}


def test_layout_change_is_failed_with_raw_kept():
    broken = fixture_html("club_riverplate.html.gz").replace("var vegaJson = ", "var x = ")
    answers = _answers(**{"/riverplate": FakeResponse(
        200, gzip.compress(broken.encode()), {"content-encoding": "gzip"})})
    result, store, _, _ = _run(answers, CLUBS)
    assert result["pages_failed"] == 1 and "LayoutChanged" in result["failed_slugs"][0]
    assert "/riverplate" in [r["page"] for r in store.rows(history.RAW_TABLE)]
    assert not [p for p in store.rows(history.POINT_TABLE) if p["slug"] == "riverplate"]
    assert history.exit_code(result) == 1


def test_500_after_retries_is_failed():
    answers = _answers(**{"/Arsenal": [FakeResponse(500, b"Server Error (500)")] * 3})
    result, _, session, _ = _run(answers, CLUBS)
    assert result["pages_failed"] == 1 and "HTTP 500" in result["failed_slugs"][0]
    assert sum(c["path"] == "/Arsenal" for c in session.calls) == 3
    assert history.exit_code(result) == 1


def test_transport_value_error_fails_one_slug_and_the_next_still_runs():
    session = FakeSession({"/riverplate": fixture_response("club_riverplate.html.gz")})
    transport = ClubEloTransport(session, min_interval=0, retry_pause=0, sleep=no_sleep)
    store = MemoryStore()
    run = history._Run(transport, store, "test-batch")
    run.club("%2e%2e")  # rejected by the white list before any request
    run.club("riverplate")
    run.flush()
    manifest = {r["slug"]: r for r in _manifest_new(store)}
    assert manifest["%2e%2e"]["status"] == "failed"
    assert "white list" in manifest["%2e%2e"]["error"]
    assert manifest["riverplate"]["status"] == "done"
    # only the good slug reached the HTTP session, and no run-level error
    assert [c["path"] for c in session.calls] == ["/riverplate"]
    assert (run.result["pages_ok"], run.result["pages_failed"]) == (1, 1)
    assert run.result["error"] is None and history.exit_code(run.result) == 1


def test_space_slug_porto_b_runs_end_to_end_via_canonical_alias():
    html = fixture_html("club_riverplate.html.gz").replace(
        '<h1><a href="/2026-09-22/riverplate">', '<h1><a href="/2026-09-22/fc-porto-b">')
    assert html != fixture_html("club_riverplate.html.gz")
    session = FakeSession({"/Porto%20B": gzip_response(html)})
    transport = ClubEloTransport(session, min_interval=0, retry_pause=0, sleep=no_sleep)
    store = MemoryStore()
    run = history._Run(transport, store, "test-batch")
    run.club("Porto B")
    run.flush()
    # the wire URL is quoted; raw page and manifest keep the logical identity
    assert [c["path"] for c in session.calls] == ["/Porto%20B"]
    manifest = _manifest_new(store)[0]
    assert (manifest["slug"], manifest["status"]) == ("Porto B", "done")
    raw = [r for r in store.rows(history.RAW_TABLE) if r["page"] == "/Porto B"][0]
    assert gzip.decompress(raw["body"]).decode("utf-8") == html
    points = [p for p in store.rows(history.POINT_TABLE) if p["slug"] == "Porto B"]
    assert points and all(p["captured_rating_date"] == date(2026, 9, 22) for p in points)
    assert (run.result["pages_ok"], run.result["pages_failed"]) == (1, 0)


def test_batches_commit_separately():
    result, store, _, _ = _run(_answers(), CLUBS, batch_size=3)
    assert result["batches"] == 2
    assert store.appends.count("clubelo_history_manifest") == 2
    assert history.exit_code(result) == 0


def test_latest_manifest_row_decides():
    later = datetime(2026, 9, 25)
    rows = [
        {"slug": "a", "status": "done", "fetched_at": T0, "_ingested_at": T0},
        {"slug": "a", "status": "failed", "fetched_at": later, "_ingested_at": later},
        {"slug": "b", "status": "failed", "fetched_at": T0, "_ingested_at": T0},
        {"slug": "b", "status": "no_page", "fetched_at": later, "_ingested_at": later},
    ]
    assert history.closed_from_manifest(rows) == {"b"}


def test_date_mismatch_is_counted_not_failed():
    html = fixture_html("club_Arsenal.html.gz").replace('href="/2026-09-22/Arsenal"', 'href="/2026-09-23/Arsenal"')
    answers = _answers(**{"/Arsenal": FakeResponse(200, gzip.compress(html.encode()), {"content-encoding": "gzip"})})
    result, _, _, _ = _run(answers, CLUBS)
    assert result["date_mismatch"] == 1 and result["pages_failed"] == 0
    assert history.exit_code(result) == 0


def test_dateless_h1_club_is_done_without_mismatch():
    original = fixture_html("club_Arsenal.html.gz")
    html = original.replace(
        '<h1><a href="/2026-09-22/Arsenal">', "<h1>").replace("</a></h1>", "</h1>")
    assert html != original and "<h1>" in html and "</a></h1>" not in html
    answers = _answers(**{"/Arsenal": FakeResponse(200, gzip.compress(html.encode()), {"content-encoding": "gzip"})})
    result, store, _, _ = _run(answers, CLUBS)
    assert result["pages_failed"] == 0 and result["date_mismatch"] == 0
    assert history.exit_code(result) == 0

    manifest = {r["slug"]: r for r in _manifest_new(store)}
    assert manifest["Arsenal"]["status"] == "done"
    assert manifest["Arsenal"]["captured_rating_date"] is None
    raw = [r for r in store.rows(history.RAW_TABLE) if r["page"] == "/Arsenal"][0]
    assert raw["rating_date"] is None
    points = [p for p in store.rows(history.POINT_TABLE) if p["slug"] == "Arsenal"]
    assert points and all(p["captured_rating_date"] is None for p in points)
    matches = [m for m in store.rows(history.MATCH_TABLE) if m["slug"] == "Arsenal"]
    assert matches and all(m["captured_rating_date"] is None for m in matches)


def test_ranking_error_is_red():
    result, _, _, _ = _run({"/Ranking": [FakeResponse(500, b"x")] * 3}, CLUBS)
    assert "HTTP 500" in result["error"]
    assert result["queue_slugs"] == []
    assert history.exit_code(result) == 1


def test_api_source_is_not_implemented():
    with pytest.raises(NotImplementedError):
        history.run_history(None, MemoryStore(), source="api")


class _Writer:
    def __init__(self, manifest=None):
        self.created, self.written, self.manifest = [], [], manifest or []
        self.reads = []

    def ensure_table(self, database, table, schema, *, partition_columns=()):
        self.created.append((database, table, schema, partition_columns))

    def scan_keys(self, database, table, columns, scope_filter=None):
        assert (database, table) == ("bronze", history.MANIFEST_TABLE)
        self.reads.append((database, table, tuple(columns)))
        if not self.manifest:
            fields = [history.SCHEMAS[table].field(col) for col in columns]
            return pa.Table.from_arrays([pa.array([], type=f.type) for f in fields], schema=pa.schema(fields))
        sub_schema = pa.schema([history.SCHEMAS[table].field(col) for col in columns])
        return pa.Table.from_pylist([{col: r.get(col) for col in columns} for r in self.manifest], schema=sub_schema)

    def commit_batch(self, rows, spec):
        self.written.append((spec.database, spec.table, rows, spec))


def test_iceberg_store_is_append_only_pyiceberg_with_run_metadata():
    writer = _Writer(_closed_except(CLUBS))
    store = history.IcebergHistoryStore(writer)
    store.ensure_tables()
    assert [(d, t, p) for d, t, _, p in writer.created] == [("bronze", t, ()) for t in history.WRITE_ORDER]
    assert writer.created[0][2].field("body").type == pa.binary()
    assert store.closed_slugs() == set(QUEUE) - set(CLUBS)
    assert writer.reads == [("bronze", history.MANIFEST_TABLE, ("slug", "status", "fetched_at", "_ingested_at"))]

    _, mem, _, _ = _run(_answers(), CLUBS)
    store.append(history.POINT_TABLE, mem.rows(history.POINT_TABLE))
    store.append(history.MATCH_TABLE, [])
    [(database, table, rows, spec)] = writer.written
    assert (database, table) == ("bronze", "clubelo_club_elo_point")
    assert (spec.mode, spec.natural_key, dict(spec.scope_filter), spec.source, spec.batch_id) == (
        "append", (), {}, "clubelo", "test-batch"
    )
    assert {r["_batch_id"] for r in rows} == {"test-batch"}
    assert {r["_source"] for r in rows} == {"clubelo_html"}


@pytest.mark.parametrize("extra", [
    {},  # all four tables of a complete batch
    {"/Arsenal": redirect_response(), "/santos-fc_2": redirect_response(),
     "/riverplate": redirect_response(), "/lsapi-4199": [network_error()] * 3},  # manifest-only batch
])
def test_store_frames_survive_real_sqlcatalog_append(tmp_path, monkeypatch, extra):
    from pyiceberg.catalog.sql import SqlCatalog
    import trino.dbapi
    from scrapers.clubelo.trino_client import ClubEloIcebergWriter

    monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: pytest.fail("Trino must not be called"))
    warehouse = tmp_path / "wh"
    warehouse.mkdir()
    cat_db = tmp_path / "cat.db"
    writer = ClubEloIcebergWriter(
        catalog_factory=lambda: SqlCatalog("hist", uri=f"sqlite:///{cat_db}", warehouse=warehouse.as_uri())
    )
    _, mem, _, _ = _run(_answers(**extra), CLUBS)
    store = history.IcebergHistoryStore(writer)
    store.ensure_tables()
    for table in history.WRITE_ORDER:
        batch_rows = [r for r in mem.rows(table) if r.get("_batch_id") == "test-batch"]
        store.append(table, batch_rows)
        if batch_rows:
            loaded = writer.load_table("bronze", table)
            assert loaded.schema().as_arrow().names == history.SCHEMAS[table].names
            assert loaded.current_snapshot().summary.additional_properties["dpf.source"] == "clubelo"
    assert store.known_slugs() == set(CLUBS)
    if not extra:
        assert store.closed_slugs() == set(CLUBS)
    else:
        assert store.closed_slugs() == {"Arsenal", "santos-fc_2", "riverplate"}


@pytest.mark.parametrize("response", [
    FakeResponse(307, b"", {"location": "/"}),
    FakeResponse(301, b"", {"location": "/Arsenal/"}),
    FakeResponse(302, b"", {"location": "/login/"}),
    FakeResponse(302, b"", {"location": "https://clubelo.com/"}),
])
def test_unexpected_redirect_is_failed_not_closed(response):
    result, store, _, _ = _run(_answers(**{"/Arsenal": response}), CLUBS)
    manifest = {r["slug"]: r for r in _manifest_new(store)}
    assert manifest["Arsenal"]["status"] == "failed"
    assert (result["redirects"], result["no_page"], result["pages_failed"]) == (1, 0, 1)
    assert result["pending_after"] == 1 and history.exit_code(result) == 1
    assert "Arsenal" not in history.closed_from_manifest(store.rows(history.MANIFEST_TABLE))


def test_truncated_ranking_does_not_close_the_history():
    html = fixture_html("Ranking.html.gz")
    # keep the first country section only: well-formed, but far too few clubs
    head = html.index('<div class="accordion-item"><div class="accordion-header"> <a href="GER">')
    second = html.index('<div class="accordion-item"><div class="accordion-header">', head + 10)
    truncated = html[:second] + "</div></div></body></html>"
    assert 0 < len(parse_ranking_slugs(truncated)[1]) < history.MIN_QUEUE
    result, store, session, _ = _run({"/Ranking": gzip_response(truncated)}, CLUBS)
    assert "expected >= 400" in result["error"]
    assert [c["path"] for c in session.calls] == ["/Ranking"]
    assert _manifest_new(store) == [] and history.exit_code(result) == 1


def test_unexpected_parse_crash_fails_the_page_not_the_queue(monkeypatch):
    real = history.parse_club_page

    def crash_on_santos(html, slug):
        if slug == "santos-fc_2":
            raise AttributeError("boom")
        return real(html, slug)

    monkeypatch.setattr(history, "parse_club_page", crash_on_santos)
    result, store, session, _ = _run(_answers(), CLUBS)
    assert (result["pages_ok"], result["pages_failed"]) == (3, 1)
    assert "AttributeError" in result["failed_slugs"][0]
    assert [c["path"] for c in session.calls][-1] == "/lsapi-4199"
    assert result["error"] is None and history.exit_code(result) == 1


def test_known_slugs_on_an_empty_manifest():
    """An empty table must not break the first daily run (Sol r1 #2, #1463)."""

    writer = _Writer()
    assert history.IcebergHistoryStore(writer).known_slugs() == set()
    assert history.IcebergHistoryStore(writer).closed_slugs() == set()
    writer.manifest = [{"slug": slug} for slug in ("Arsenal", "riverplate", "Arsenal")]
    assert history.IcebergHistoryStore(writer).known_slugs() == {"Arsenal", "riverplate"}
    assert writer.reads == [
        ("bronze", history.MANIFEST_TABLE, ("slug",)),
        ("bronze", history.MANIFEST_TABLE, ("slug", "status", "fetched_at", "_ingested_at")),
        ("bronze", history.MANIFEST_TABLE, ("slug",)),
    ]


@pytest.mark.parametrize("interval,expected", [(None, 1.0), ("2", 2.0), ("1.5", 1.5)])
def test_cli_history_interval_reaches_real_transport(tmp_path, monkeypatch, interval, expected):
    import importlib
    import json
    import sys
    from contextlib import nullcontext

    import requests

    session = FakeSession(_answers())
    session.close = MagicMock()
    store = MemoryStore(_closed_except(CLUBS))
    now = [0.0]
    request_times = []
    original_get = session.get

    def get(url, **kwargs):
        request_times.append(now[0])
        return original_get(url, **kwargs)

    def sleep(seconds):
        now[0] += seconds

    def transport(session, **kwargs):
        return ClubEloTransport(session, clock=lambda: now[0], sleep=sleep, **kwargs)

    monkeypatch.setattr(session, "get", get)
    monkeypatch.setattr(requests, "Session", lambda: nullcontext(session))
    monkeypatch.setattr(history, "ClubEloTransport", transport)
    monkeypatch.setattr(history, "IcebergHistoryStore", lambda: store)
    output = tmp_path / "history.json"
    args = ["run_clubelo_scraper.py", "--mode", "history", "--output", str(output)]
    if interval is not None:
        args += ["--history-min-interval", interval]
    monkeypatch.setattr(sys, "argv", args)
    runner = importlib.import_module("dags.scripts.run_clubelo_scraper")
    assert runner.main() == 0
    assert len(request_times) == 5
    assert all(b - a >= expected for a, b in zip(request_times, request_times[1:]))
    # No real waits or HTTP/SQL: full parsing and writes use the fixture store.
    assert now[0] == 4 * expected
    assert json.loads(output.read_text())["pending_after"] == 0
    assert store.ensured
    session.close.assert_called_once_with()


@pytest.mark.parametrize("interval", [0, -1, 0.5, float("nan"), float("inf"), -float("inf")])
def test_run_default_rejects_invalid_interval_before_side_effects(monkeypatch, interval):
    import requests

    session = MagicMock()
    store = MagicMock()
    monkeypatch.setattr(requests, "Session", session)
    monkeypatch.setattr(history, "IcebergHistoryStore", store)
    with pytest.raises(ValueError, match="finite and >= 1"):
        history.run_default(min_interval=interval)
    session.assert_not_called()
    store.assert_not_called()
