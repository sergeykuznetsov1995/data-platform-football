"""ClubElo daily snapshot (#1463): fixtures over a fake HTTP, stores in memory.

The /Ranking and /Results fixtures of 2026-09-24 (rating date 2026-09-22),
the history manifest pre-closes every linked slug except the clubs whose page
fixtures exist, so the new-slug branch fetches exactly those.
"""

from __future__ import annotations

import gzip
from datetime import date, datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from scrapers.clubelo import daily, history, parse
from scrapers.clubelo.parse import parse_ranking_slugs
from scrapers.clubelo.transport import ClubEloTransport
from tests.unit.scrapers.clubelo_fakes import (
    FIXTURE_DIR,
    FakeResponse,
    FakeSession,
    MemoryStore,
    fixture_html,
    fixture_response,
    gzip_response,
    network_error,
    no_sleep,
)

RATING_DATE = date(2026, 9, 22)
QUEUE = parse_ranking_slugs(fixture_html("Ranking.html.gz"))[1]
NEW = ["Arsenal", "santos-fc_2", "riverplate", "lsapi-4199"]  # /Ranking order
T0 = datetime(2026, 9, 24, 12, 0, 0)


class MemoryDailyStore:
    """In-memory ``IcebergDailyStore``: replace by rating_date, MERGE by key."""

    def __init__(self, counts: Optional[Dict[date, int]] = None) -> None:
        self.snapshot: Dict[date, List[Dict]] = {}
        self.results: Dict[Tuple, Dict] = {}
        self.counts = dict(counts or {})
        self.replaces: List[date] = []
        self.fixtures: Dict[date, List[Dict]] = {}

    def ensure_tables(self) -> None:
        pass

    def snapshot_counts(self, rating_date):
        earlier = [d for d in self.counts if d < rating_date]
        return self.counts.get(rating_date), (self.counts[max(earlier)] if earlier else None)

    def replace_snapshot(self, rating_date, rows):
        assert all(r["rating_date"] == rating_date for r in rows)
        self.replaces.append(rating_date)
        self.snapshot[rating_date] = list(rows)
        self.counts[rating_date] = sum(not r["is_provisional"] for r in rows)
        return len(rows)

    def replace_fixtures(self, rating_date, rows):
        assert rows and all(r["rating_date"] == rating_date for r in rows)
        self.fixtures[rating_date] = list(rows)
        return len(rows)

    def merge_results(self, rows):
        for row in rows:
            self.results[tuple(row[k] for k in daily.RESULT_KEYS)] = row

    def results_present(self, rating_date):
        return any(r["rating_date"] == rating_date for r in self.results.values())

    def fixtures_present(self, rating_date):
        return bool(self.fixtures.get(rating_date))


def _manifest_closed_except(open_slugs):
    return [{"slug": s, "status": "done", "fetched_at": T0, "_ingested_at": T0}
            for s in QUEUE if s not in open_slugs]


def _answers(**extra):
    answers = {"/Ranking": fixture_response("Ranking.html.gz"),
               "/Results": fixture_response("Results.html.gz"),
               "/Fixtures": fixture_response("Fixtures.html.gz")}
    for slug in NEW:
        answers[f"/{slug}"] = fixture_response(f"club_{slug}.html.gz")
    answers.update(extra)
    return answers


def _run(answers=None, *, store=None, open_slugs=NEW, limit=10, retries=3):
    session = FakeSession(answers or _answers())
    transport = ClubEloTransport(session, min_interval=0, retry_pause=0, sleep=no_sleep)
    store = store or MemoryDailyStore()
    history_store = MemoryStore(_manifest_closed_except(open_slugs))
    sent, slept = [], []
    # #1465: the daily run sends no Telegram — any call of the platform
    # notifier would land in ``sent``
    with patch.object(history, "notify", sent.append):
        result = daily.run_daily(
            transport, store, history_store, sleep=slept.append,
            results_retries=retries, new_slugs_limit=limit, batch_id="test-daily",
        )
    return result, store, history_store, session, sent, slept


def _results_with_date(day: str) -> FakeResponse:
    html = fixture_html("Results.html.gz").replace(
        '<h1><a href="/2026-09-22/Results">', f'<h1><a href="/{day}/Results">', 1)
    return gzip_response(html)


def test_complete_run_writes_snapshot_results_and_new_slugs():
    result, store, hist, session, sent, slept = _run()
    assert daily.exit_code(result) == 0 and sent == [] and slept == []
    assert result["rating_date"] == "2026-09-22"
    assert result["page_created_at"] == "2026-09-24T08:50:18"
    assert (result["rows"], result["provisional"], result["snapshot_rows"]) == (1741, 53, 1794)
    assert result["levels_matched_pct"] == 98.91 and result["elo_precise_matched"] == 100
    assert (result["results_rows"], result["results_final"], result["results_attempts"]) == (63, 59, 1)
    assert result["same_date"] is False and result["written"] is True
    # Ranking + Results wire bytes are the daily cost; the club pages come on top
    assert result["wire_bytes_daily"] == 88609 + 46210
    assert result["wire_bytes"] == result["wire_bytes_daily"] + sum(
        len(session.answers[f"/{s}"].raw.wire) for s in NEW) + result["fixtures_wire_bytes"]
    assert result["requests"] == 2 + 4 + 1
    # #1982 step 1: /Fixtures raw comes last, after the club pages
    assert result["fixtures_raw"] is True and result["fixtures_error"] is None
    assert result["fixtures_wire_bytes"] == len(session.answers["/Fixtures"].raw.wire)
    assert (result["history_new_candidates"], result["history_new_fetched"],
            result["history_new_ok"], result["history_new_failed"]) == (4, 4, 4, 0)

    rows = store.snapshot[RATING_DATE]
    assert len(rows) == 1794
    bayern = rows[0]
    assert (bayern["club_key"], bayern["elo"], bayern["model_version"], bayern["_batch_id"]) == (
        "Bayern", 2046, "web-2026", "test-daily")
    assert bayern["page_created_at"] == datetime(2026, 9, 24, 8, 50, 18)
    assert isinstance(bayern["fetched_at"], datetime)
    assert len(store.results) == 63
    # raw-first: both pages and the four club pages, gzip bytes of the body
    raw = hist.rows(history.RAW_TABLE)
    assert [r["page"] for r in raw] == ["/Ranking", "/Results"] + [f"/{s}" for s in NEW] + ["/Fixtures"]
    assert gzip.decompress(raw[0]["body"]).decode("utf-8") == fixture_html("Ranking.html.gz")
    manifest = [r for r in hist.rows(history.MANIFEST_TABLE) if r.get("_batch_id") == "test-daily"]
    assert sorted(r["slug"] for r in manifest) == sorted(NEW)
    assert {r["rating_date"] for r in manifest} == {RATING_DATE}


def test_date_comes_from_the_page_not_the_run_date():
    result, store, *_ = _run()
    assert list(store.snapshot) == [RATING_DATE]  # the run is on 2026-09-24+
    assert {r["rating_date"] for r in store.snapshot[RATING_DATE]} == {RATING_DATE}


def test_new_slugs_are_limited_and_known_ones_skipped():
    result, _, hist, session, *_ = _run(limit=2)
    assert (result["history_new_candidates"], result["history_new_fetched"]) == (4, 2)
    fetched = [c["path"] for c in session.calls][2:]
    assert fetched == ["/Arsenal", "/santos-fc_2", "/Fixtures"]
    assert daily.exit_code(result) == 0


def test_failed_new_slug_is_red_but_snapshot_stays():
    answers = _answers(**{"/riverplate": [FakeResponse(500), FakeResponse(500), FakeResponse(500)]})
    result, store, *_ = _run(answers)
    assert result["history_new_failed"] == 1 and result["written"] is True
    assert daily.exit_code(result) == 1  # partial failure → non-zero exit
    assert RATING_DATE in store.snapshot and len(store.results) == 63


def test_same_rating_date_is_a_replace_without_alert_or_new_slugs():
    store = MemoryDailyStore({RATING_DATE: 1741, date(2026, 9, 21): 1740})
    result, store, _, session, sent, _ = _run(store=store)
    assert daily.exit_code(result) == 0 and sent == []
    assert result["same_date"] is True and store.replaces == [RATING_DATE]
    assert result["history_new_fetched"] == 0
    assert [c["path"] for c in session.calls] == ["/Ranking", "/Results", "/Fixtures"]
    assert result["wire_bytes_daily"] == 88609 + 46210
    assert result["wire_bytes"] == result["wire_bytes_daily"] + result["fixtures_wire_bytes"]


def test_same_date_with_stored_results_does_not_fetch_results_again():
    store = MemoryDailyStore()
    _run(store=store)
    store.fixtures[RATING_DATE] = [{"rating_date": RATING_DATE}]  # fixtures of the date stored
    result, store, _, session, sent, _ = _run(store=store)
    assert [c["path"] for c in session.calls] == ["/Ranking"]
    assert result["results_skipped"] is True and result["results_rows"] == 0
    assert result["same_date"] is True and store.replaces == [RATING_DATE, RATING_DATE]
    assert daily.exit_code(result) == 0 and sent == []
    assert len(store.results) == 63


def test_results_ahead_of_ranking_are_fetched_again_on_the_same_date():
    # M-09: /Ranking 2026-09-22, /Results 2026-09-23 stored — the same /Ranking
    # date fetches /Results again (it may have moved on; no rows of 09-22 stored)
    store = MemoryDailyStore()
    answers = lambda: _answers(**{"/Results": _results_with_date("2026-09-23")})
    _run(answers(), store=store)
    result, store, _, session, *_ = _run(answers(), store=store)
    assert [c["path"] for c in session.calls] == ["/Ranking", "/Results", "/Fixtures"]
    assert result["results_skipped"] is False and daily.exit_code(result) == 0


def test_new_date_fetches_results_even_when_earlier_results_are_stored():
    store = MemoryDailyStore()
    _run(store=store)
    result, store, _, session, *_ = _run(
        _answers(**{"/Ranking": _ranking_with_date("2026-09-23"),
                    "/Results": _results_with_date("2026-09-23")}), store=store)
    assert [c["path"] for c in session.calls][:2] == ["/Ranking", "/Results"]
    assert result["results_skipped"] is False and daily.exit_code(result) == 0


def test_completeness_against_the_previous_date_guards_a_new_partition():
    # the new rating date has no partition yet: G2 still compares with 2026-09-21
    store = MemoryDailyStore({date(2026, 9, 21): 2100})
    result, store, _, _, sent, _ = _run(store=store)
    assert result["check"].startswith("G2 1741 clubs")
    assert store.replaces == [] and store.results == {}
    assert daily.exit_code(result) == 1 and sent == []


@pytest.mark.parametrize("elo_rows, same, previous, check", [
    (1479, None, None, "G1"),
    (1500, None, 1800, "G2"),
    (1700, 1900, None, "G3"),
])
def test_check_completeness_refuses(elo_rows, same, previous, check):
    with pytest.raises(daily.GuardRefused, match=check):
        daily.check_completeness(elo_rows, same, previous)


def test_check_completeness_passes():
    daily.check_completeness(1480, None, None)
    daily.check_completeness(1581, None, 1733)
    daily.check_completeness(1741, 1741, 1741)
    daily.check_completeness(1700, 1850, 1780)


def test_winter_prune_20261227_ranking_fixture_passes_parse_and_completeness():
    fixture_path = (
        Path(__file__).resolve().parents[2]
        / "fixtures"
        / "clubelo"
        / "20261227"
        / "Ranking.html.gz"
    )
    html = gzip.decompress(fixture_path.read_bytes()).decode("utf-8")
    ranking = parse.parse_ranking(html)
    parse.check_ranking(ranking)
    assert ranking.rating_date == date(2026, 12, 27)
    assert ranking.elo_rows == 1581
    assert ranking.accordion_matched == 1581
    daily.check_completeness(ranking.elo_rows, same=None, previous=1733)


def test_layout_change_writes_nothing_parsed_and_names_the_check():
    broken = fixture_html("Ranking.html.gz").replace("eloData = [", "eloRows = [")
    result, store, hist, session, sent, _ = _run(_answers(**{"/Ranking": gzip_response(broken)}))
    assert result["check"] == "C1 eloData not found"
    assert daily.exit_code(result) == 1 and sent == []
    assert store.snapshot == {} and store.results == {}
    assert [r["page"] for r in hist.rows(history.RAW_TABLE)] == ["/Ranking"]  # raw kept
    assert [c["path"] for c in session.calls] == ["/Ranking"]


def _ranking_with_date(day: str) -> FakeResponse:
    html = fixture_html("Ranking.html.gz").replace(
        '<h1><a href="/2026-09-22/Ranking">', f'<h1><a href="/{day}/Ranking">', 1)
    return gzip_response(html)


def test_newer_results_are_written_with_their_own_date():
    # owner decision 25.09 (M-09): /Ranking 2026-09-22, /Results 2026-09-23 → both written
    result, store, _, session, sent, slept = _run(
        _answers(**{"/Results": _results_with_date("2026-09-23")}))
    assert daily.exit_code(result) == 0 and sent == [] and slept == []
    assert (result["rating_date"], result["results_rating_date"]) == ("2026-09-22", "2026-09-23")
    assert result["results_attempts"] == 1
    assert list(store.snapshot) == [RATING_DATE]
    assert len(store.results) == 63
    assert {r["rating_date"] for r in store.results.values()} == {date(2026, 9, 23)}


def test_older_results_retry_three_times_then_nothing_written():
    stale = [fixture_response("Results.html.gz") for _ in range(4)]  # h1 2026-09-22
    result, store, hist, session, sent, slept = _run(
        _answers(**{"/Ranking": _ranking_with_date("2026-09-23"), "/Results": stale}))
    assert slept == [daily.RESULTS_RETRY_PAUSE] * 3
    assert [c["path"] for c in session.calls].count("/Results") == 4
    assert result["results_attempts"] == 4
    assert result["check"].startswith("M-09 /Results h1 date 2026-09-22 older than /Ranking 2026-09-23")
    assert store.snapshot == {} and store.results == {}
    assert daily.exit_code(result) == 1 and sent == []


def test_older_results_catch_up_on_a_retry():
    answers = _answers(**{"/Ranking": _ranking_with_date("2026-09-23"),
                          "/Results": [fixture_response("Results.html.gz"),
                                       _results_with_date("2026-09-23")]})
    result, store, _, _, _, slept = _run(answers)
    assert slept == [daily.RESULTS_RETRY_PAUSE] and result["results_attempts"] == 2
    assert daily.exit_code(result) == 0 and len(store.results) == 63



@pytest.mark.parametrize("answer", [FakeResponse(403), [network_error()] * 3, FakeResponse(302)])
def test_fixtures_failure_never_reddens_the_run(answer, caplog):
    # #1982 step 1: /Fixtures is raw-only and best effort
    result, store, hist, *_ = _run(_answers(**{"/Fixtures": answer}))
    assert daily.exit_code(result) == 0 and result["written"] is True
    assert result["fixtures_raw"] is False and result["fixtures_error"]
    assert RATING_DATE in store.snapshot and len(store.results) == 63
    assert "/Fixtures" not in [r["page"] for r in hist.rows(history.RAW_TABLE)]
    assert "ClubElo /Fixtures failed" in caplog.text and store.fixtures == {}


def _live_fixtures() -> FakeResponse:
    path = FIXTURE_DIR.parent / "20261030" / "Fixtures.html.gz"
    return FakeResponse(200, path.read_bytes(), {"content-encoding": "gzip"})


def test_empty_fixtures_page_writes_no_fixture_rows():
    # 24.09: no matches announced — data truth, not a failure
    result, store, *_ = _run()
    assert result["fixtures_raw"] is True and result["fixtures_error"] is None
    assert result["fixtures_rows"] == 0 and result["fixtures_rating_date"] == "2026-09-22"
    assert store.fixtures == {}


def test_live_fixtures_replace_their_rating_date():
    result, store, *_ = _run(_answers(**{"/Fixtures": _live_fixtures()}))
    assert daily.exit_code(result) == 0 and result["fixtures_error"] is None
    assert result["fixtures_rows"] == 50 and result["fixtures_rating_date"] == "2026-10-30"
    rows = store.fixtures[date(2026, 10, 30)]
    assert len(rows) == 50 and len({r["game_id"] for r in rows}) == 50
    first = rows[0]
    assert (first["game_id"], first["model_version"], first["_batch_id"]) == (
        1709689, "web-2026", "test-daily")
    assert first["page_created_at"] == datetime(2026, 10, 30, 16, 20, 19)
    assert isinstance(first["fetched_at"], datetime)
    assert set(first) == set(daily.FIXTURE_SCHEMA.names)


def test_fixtures_layout_change_writes_nothing_and_stays_green(caplog):
    broken = gzip.decompress(_live_fixtures().raw.wire).decode("utf-8").replace(
        "data-live-status-game-id", "data-game", 1)
    result, store, hist, *_ = _run(_answers(**{"/Fixtures": gzip_response(broken)}))
    assert daily.exit_code(result) == 0 and result["written"] is True
    assert result["fixtures_raw"] is True and "LayoutChanged" in result["fixtures_error"]
    assert store.fixtures == {} and RATING_DATE in store.snapshot
    assert [r["page"] for r in hist.rows(history.RAW_TABLE)][-1] == "/Fixtures"


def test_store_replace_fixtures_uses_its_own_partition():
    _, mem, *_ = _run(_answers(**{"/Fixtures": _live_fixtures()}))
    writer = MagicMock()
    writer.commit_batch.side_effect = lambda rows, spec: MagicMock(rows_deduped=len(rows))
    day = date(2026, 10, 30)
    assert daily.IcebergDailyStore(writer).replace_fixtures(day, mem.fixtures[day]) == 50
    rows, spec = writer.commit_batch.call_args.args
    assert len(rows) == 50
    assert (spec.database, spec.table, spec.mode, spec.natural_key, dict(spec.scope_filter), spec.source) == (
        "bronze",
        "clubelo_fixture",
        "replace_scope",
        ("rating_date", "game_id"),
        {"rating_date": day},
        "clubelo",
    )


def test_block_stops_the_run():
    result, store, _, _, sent, _ = _run(_answers(**{"/Results": FakeResponse(403)}))
    assert result["blocked"] and daily.exit_code(result) == 1
    assert store.snapshot == {} and sent == []


def test_red_run_logs_and_sends_no_telegram(caplog):
    broken = fixture_html("Ranking.html.gz").replace("eloData = [", "eloRows = [")
    with patch("utils.alerts.send_telegram_message", create=True) as tg:
        result, *_, sent, _ = _run(_answers(**{"/Ranking": gzip_response(broken)}))
    assert daily.exit_code(result) == 1 and sent == [] and not tg.called
    assert "ClubElo daily check failed, nothing written: C1 eloData not found" in caplog.text
    assert "notifier" not in daily.run_daily.__code__.co_varnames


def test_network_failure_is_an_error():
    result, store, *_ = _run(_answers(**{"/Ranking": [network_error()] * 3}))
    assert "ClubEloFetchError" in result["error"] and daily.exit_code(result) == 1
    assert store.snapshot == {}


def test_results_merge_updates_is_final():
    # #1465: the same rating date does not fetch /Results again, so the update
    # comes with a new /Ranking date (/Results may run ahead of /Ranking, M-09)
    store = MemoryDailyStore()
    _run(_answers(**{"/Ranking": _ranking_with_date("2026-09-21")}), store=store)
    key = (date(2026, 9, 22), "audax-italiano", "colo-colo")
    assert store.results[key]["is_final"] is False
    final = fixture_html("Results.html.gz").replace(
        '<td class="r"><span class="min961"></span></td> <td class="r"><span class="min961"></span></td> </tr>',
        '<td class="r"><span class="min961">12.5<span class="min961"> ±80</span></span></td> '
        '<td class="r"><span class="min961">-3.0<span class="min961"> ±70</span></span></td> </tr>', 1)
    result, store, *_ = _run(_answers(**{"/Results": gzip_response(final)}), store=store)
    assert daily.exit_code(result) == 0 and len(store.results) == 63
    assert store.results[key]["is_final"] is True and store.results[key]["game_delta"] == 12.5


# --- IcebergDailyStore wiring (PyIcebergBronzeWriter mocked + real SqlCatalog e2e) ---

def test_store_replace_snapshot_uses_replace_scope():
    writer = MagicMock()
    writer.commit_batch.return_value = MagicMock(rows_deduped=2)
    rows = [
        {"rating_date": RATING_DATE, "club_key": "Bayern", "slug": "Bayern", "elo": 2046,
         "is_provisional": False, "_batch_id": "b-snap"},
        {"rating_date": RATING_DATE, "club_key": "~GER:Lok Leipzig", "elo": 1255,
         "is_provisional": True, "_batch_id": "b-snap"},
    ]
    assert daily.IcebergDailyStore(writer).replace_snapshot(RATING_DATE, rows) == 2
    sent_rows, spec = writer.commit_batch.call_args.args
    assert sent_rows == rows
    assert (spec.database, spec.table, spec.mode, spec.natural_key, dict(spec.scope_filter)) == (
        "bronze", "clubelo_rank_snapshot", "replace_scope", ("rating_date", "club_key"), {"rating_date": RATING_DATE},
    )
    assert spec.source == "clubelo"
    assert spec.batch_id == "b-snap"
    assert spec.min_replace_ratio == daily.MIN_REPLACE_RATIO


def test_store_merge_results_delegates_to_commit_upsert_scopes():
    writer = MagicMock()
    rows = [
        {"match_date": RATING_DATE, "home_key": "a", "away_key": "~COL:Jaguares",
         "home_rank": None, "away_rank": 12, "is_final": False, "_batch_id": "b-res"},
    ]
    daily.IcebergDailyStore(writer).merge_results(rows)
    writer.commit_upsert_scopes.assert_called_once()
    (scopes,) = writer.commit_upsert_scopes.call_args.args
    kwargs = writer.commit_upsert_scopes.call_args.kwargs
    assert scopes == [({"match_date": RATING_DATE}, rows)]
    assert (kwargs["database"], kwargs["table"], kwargs["natural_key"], kwargs["source"], kwargs["batch_id"]) == (
        "bronze", "clubelo_result", ("match_date", "home_key", "away_key"), "clubelo", "b-res"
    )
    assert "fetched_at" in kwargs["compare_ignore_columns"]


def test_store_merge_results_multi_date_is_atomic_on_sqlcatalog(tmp_path):
    """Multi-date /Results commits all match_date partitions in ONE atomic snapshot (#2732)."""
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.clubelo.iceberg_writer import ClubEloIcebergWriter

    warehouse = tmp_path / "wh"
    warehouse.mkdir()
    cat_db = tmp_path / "cat.db"
    writer = ClubEloIcebergWriter(
        catalog_factory=lambda: SqlCatalog("res_atomic", uri=f"sqlite:///{cat_db}", warehouse=warehouse.as_uri()),
        max_commit_retries=1,
    )
    store = daily.IcebergDailyStore(writer)
    store.ensure_tables()

    d1, d2, d3 = date(2026, 9, 20), date(2026, 9, 21), date(2026, 9, 22)
    rdate1 = date(2026, 9, 22)
    rdate2 = date(2026, 9, 23)

    def _row(mdate, home, away, *, is_final, game_delta, rdate, batch_id):
        return {
            "match_date": mdate,
            "home_key": home,
            "away_key": away,
            "row_seq": 0,
            "is_final": is_final,
            "game_delta": game_delta,
            "rating_date": rdate,
            "page_created_at": T0,
            "fetched_at": T0,
            "model_version": "web-2026",
            "_source": "clubelo_html",
            "_ingested_at": T0,
            "_batch_id": batch_id,
        }

    # Initial 2-date batch commits as a single overwrite snapshot.
    store.merge_results([
        _row(d1, "A", "B", is_final=True, game_delta=5.0, rdate=rdate1, batch_id="b1"),
        _row(d1, "C", "D", is_final=False, game_delta=None, rdate=rdate1, batch_id="b1"),
        _row(d2, "E", "F", is_final=False, game_delta=None, rdate=rdate1, batch_id="b1"),
    ])
    snaps_after_first = writer.load_table("bronze", daily.RESULT_TABLE).snapshots()
    assert len(snaps_after_first) == 1
    assert snaps_after_first[0].summary.additional_properties["dpf.source"] == "clubelo"
    assert snaps_after_first[0].summary.additional_properties["dpf.operation"] == "upsert-scope"

    # Simulated commit failure leaves ZERO partial rows for rdate2 (results_present stays False).
    class _FailingTable:
        def __init__(self, inner):
            self._inner = inner

        def schema(self):
            return self._inner.schema()

        def scan(self, *a, **kw):
            return self._inner.scan(*a, **kw)

        def current_snapshot(self):
            return self._inner.current_snapshot()

        def overwrite(self, *a, **kw):
            raise RuntimeError("transient Lakekeeper failure")

    orig_load = writer.load_table
    writer.load_table = lambda db, tbl: _FailingTable(orig_load(db, tbl))
    with pytest.raises(RuntimeError, match="transient Lakekeeper failure"):
        store.merge_results([
            _row(d1, "C", "D", is_final=True, game_delta=3.0, rdate=rdate2, batch_id="b-fail"),
            _row(d2, "E", "F", is_final=True, game_delta=4.0, rdate=rdate2, batch_id="b-fail"),
            _row(d3, "G", "H", is_final=False, game_delta=None, rdate=rdate2, batch_id="b-fail"),
        ])
    writer.load_table = orig_load
    assert store.results_present(rdate2) is False
    assert len(writer.load_table("bronze", daily.RESULT_TABLE).snapshots()) == 1

    # Retry succeeds atomically across d1, d2, d3 while keeping untouched (d1, A, B).
    store.merge_results([
        _row(d1, "C", "D", is_final=True, game_delta=3.0, rdate=rdate2, batch_id="b2"),
        _row(d2, "E", "F", is_final=True, game_delta=4.0, rdate=rdate2, batch_id="b2"),
        _row(d3, "G", "H", is_final=False, game_delta=None, rdate=rdate2, batch_id="b2"),
    ])
    assert store.results_present(rdate2) is True
    all_rows = {
        (r["match_date"], r["home_key"], r["away_key"]): (r["is_final"], r["game_delta"], r["_batch_id"])
        for r in writer.scan_table("bronze", daily.RESULT_TABLE).to_pylist()
    }
    assert all_rows == {
        (d1, "A", "B"): (True, 5.0, "b1"),
        (d1, "C", "D"): (True, 3.0, "b2"),
        (d2, "E", "F"): (True, 4.0, "b2"),
        (d3, "G", "H"): (False, None, "b2"),
    }
    for snap in writer.load_table("bronze", daily.RESULT_TABLE).snapshots():
        assert snap.summary.additional_properties["dpf.source"] == "clubelo"
        assert snap.summary.additional_properties["dpf.operation"] == "upsert-scope"

    # Re-merging identical rows with newer fetched_at is idempotent (0 new snapshots).
    from datetime import timedelta

    snaps_before = len(writer.load_table("bronze", daily.RESULT_TABLE).snapshots())
    t1 = T0 + timedelta(hours=4)

    def _row_later(mdate, home, away, *, is_final, game_delta, rdate, batch_id):
        row = _row(mdate, home, away, is_final=is_final, game_delta=game_delta, rdate=rdate, batch_id=batch_id)
        row["fetched_at"] = t1
        row["_ingested_at"] = t1
        return row

    store.merge_results([
        _row_later(d1, "C", "D", is_final=True, game_delta=3.0, rdate=rdate2, batch_id="b3"),
        _row_later(d2, "E", "F", is_final=True, game_delta=4.0, rdate=rdate2, batch_id="b3"),
        _row_later(d3, "G", "H", is_final=False, game_delta=None, rdate=rdate2, batch_id="b3"),
    ])
    assert len(writer.load_table("bronze", daily.RESULT_TABLE).snapshots()) == snaps_before


def test_store_snapshot_counts_same_and_previous():
    writer = MagicMock()
    writer.scan_keys.return_value = pa.table({
        "rating_date": pa.array(
            [RATING_DATE, RATING_DATE, date(2026, 9, 21), date(2026, 9, 20), date(2026, 9, 25)],
            type=pa.date32(),
        ),
        "is_provisional": pa.array([False, True, False, False, False], type=pa.bool_()),
    })
    assert daily.IcebergDailyStore(writer).snapshot_counts(RATING_DATE) == (1, 1)
    writer.scan_keys.assert_called_once_with(
        "bronze", "clubelo_rank_snapshot", ("rating_date", "is_provisional")
    )
    writer.scan_keys.return_value = pa.table({
        "rating_date": pa.array([date(2026, 9, 21), date(2026, 9, 21)], type=pa.date32()),
        "is_provisional": pa.array([False, False], type=pa.bool_()),
    })
    assert daily.IcebergDailyStore(writer).snapshot_counts(RATING_DATE) == (None, 2)
    writer.scan_keys.return_value = pa.table({
        "rating_date": pa.array([], type=pa.date32()),
        "is_provisional": pa.array([], type=pa.bool_()),
    })
    assert daily.IcebergDailyStore(writer).snapshot_counts(RATING_DATE) == (None, None)


def test_store_results_present_by_results_date():
    writer = MagicMock()
    writer.scan_keys.return_value = pa.table({"rating_date": pa.array([RATING_DATE], type=pa.date32())})
    assert daily.IcebergDailyStore(writer).results_present(RATING_DATE) is True
    writer.scan_keys.assert_called_once_with(
        "bronze", "clubelo_result", ("rating_date",), scope_filter={"rating_date": RATING_DATE}
    )
    writer.scan_keys.return_value = pa.table({"rating_date": pa.array([], type=pa.date32())})
    assert daily.IcebergDailyStore(writer).results_present(RATING_DATE) is False


def test_store_creates_date_partitioned_tables():
    writer = MagicMock()
    daily.IcebergDailyStore(writer).ensure_tables()
    calls = {c.args[1]: c for c in writer.ensure_table.call_args_list}
    assert calls["clubelo_rank_snapshot"].kwargs["partition_columns"] == ("rating_date",)
    assert calls["clubelo_result"].kwargs["partition_columns"] == ("match_date",)
    assert calls["clubelo_fixture"].kwargs["partition_columns"] == ("rating_date",)
    assert calls["clubelo_rank_snapshot"].args[2].field("rating_date").type == pa.date32()


def test_results_and_snapshot_survive_real_pyiceberg_alignment(tmp_path):
    """Real ClubElo fixture rows pass PyIcebergBronzeWriter alignment and schema creation."""
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.clubelo.trino_client import ClubEloIcebergWriter

    warehouse = tmp_path / "wh"
    warehouse.mkdir()
    cat_db = tmp_path / "cat.db"
    writer = ClubEloIcebergWriter(
        catalog_factory=lambda: SqlCatalog("t", uri=f"sqlite:///{cat_db}", warehouse=warehouse.as_uri())
    )
    _, mem, *_ = _run(_answers(**{"/Fixtures": _live_fixtures()}))
    store = daily.IcebergDailyStore(writer)
    store.ensure_tables()
    assert store.replace_snapshot(RATING_DATE, mem.snapshot[RATING_DATE]) == 1794
    store.merge_results(list(mem.results.values()))
    assert store.replace_fixtures(date(2026, 10, 30), mem.fixtures[date(2026, 10, 30)]) == 50

    snap = writer.scan_table("bronze", daily.SNAPSHOT_TABLE)
    assert snap.num_rows == 1794
    assert snap["is_provisional"].to_pylist().count(True) == 53
    assert snap["elo_precise"].null_count == 1794 - 100
    assert writer.scan_table("bronze", daily.RESULT_TABLE).num_rows == len(mem.results)
    assert writer.scan_table("bronze", daily.FIXTURE_TABLE).num_rows == 50


def test_real_sqlcatalog_daily_end_to_end_makes_zero_trino_calls(tmp_path, monkeypatch):
    """Full run_daily against real PyIceberg SqlCatalog with zero Trino queries (#2732)."""
    from pyiceberg.catalog.sql import SqlCatalog
    import trino.dbapi
    from scrapers.base.trino_manager import TrinoTableManager
    from scrapers.clubelo.trino_client import ClubEloIcebergWriter

    monkeypatch.delenv("TRINO_SRC_CLUBELO_PASSWORD", raising=False)
    monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: pytest.fail("Trino dbapi.connect must not be called"))
    monkeypatch.setattr(
        TrinoTableManager, "_create_connection", lambda self: pytest.fail("TrinoTableManager must not connect")
    )

    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    cat_db = tmp_path / "catalog.db"
    factory = lambda: SqlCatalog("clubelo_e2e", uri=f"sqlite:///{cat_db}", warehouse=warehouse.as_uri())

    daily_writer = ClubEloIcebergWriter(catalog_factory=factory)
    hist_writer = ClubEloIcebergWriter(catalog_factory=factory)
    store = daily.IcebergDailyStore(daily_writer)
    hist_store = history.IcebergHistoryStore(hist_writer)

    # Pre-close all slugs except NEW so run_daily fetches the 4 fixture club pages.
    hist_store.ensure_tables()
    hist_store.append(history.MANIFEST_TABLE, [
        {
            "slug": s,
            "status": "done",
            "fetched_at": T0,
            "rating_date": RATING_DATE,
            "model_version": history.MODEL_VERSION,
            "_source": history.SOURCE,
            "_ingested_at": T0,
            "_batch_id": "seed-manifest",
        }
        for s in QUEUE if s not in NEW
    ])

    # Day 1: /Ranking 2026-09-21, /Results 2026-09-22 (M-09) -> seeds non-final rows on match_date=2026-09-22.
    day1 = date(2026, 9, 21)
    session = FakeSession(_answers(**{
        "/Ranking": _ranking_with_date("2026-09-21"),
        "/Fixtures": _live_fixtures(),
    }))
    transport = ClubEloTransport(session, min_interval=0, retry_pause=0, sleep=no_sleep)
    res1 = daily.run_daily(
        transport, store, hist_store, sleep=no_sleep, results_retries=0, new_slugs_limit=10, batch_id="e2e-day1"
    )
    assert daily.exit_code(res1) == 0
    assert res1["rating_date"] == "2026-09-21"
    assert (res1["rows"], res1["provisional"], res1["snapshot_rows"]) == (1741, 53, 1794)
    assert res1["results_rows"] == 63 and res1["fixtures_rows"] == 50
    assert res1["history_new_ok"] == 4
    assert store.snapshot_counts(day1) == (1741, None)
    assert store.results_present(RATING_DATE) is True
    assert store.fixtures_present(date(2026, 10, 30)) is True

    # Verify schemas and partition specs match Bronze contract.
    snap_tbl = daily_writer.load_table("bronze", daily.SNAPSHOT_TABLE)
    res_tbl = daily_writer.load_table("bronze", daily.RESULT_TABLE)
    fix_tbl = daily_writer.load_table("bronze", daily.FIXTURE_TABLE)
    assert [f.name for f in snap_tbl.spec().fields] == ["rating_date"]
    assert [f.name for f in res_tbl.spec().fields] == ["match_date"]
    assert [f.name for f in fix_tbl.spec().fields] == ["rating_date"]
    assert snap_tbl.schema().as_arrow().names == daily.SNAPSHOT_SCHEMA.names
    assert res_tbl.schema().as_arrow().names == daily.RESULT_SCHEMA.names
    assert fix_tbl.schema().as_arrow().names == daily.FIXTURE_SCHEMA.names

    # Day 2: /Ranking 2026-09-22 + updated /Results 2026-09-22 -> upsert_scope updates match_date=2026-09-22.
    final_html = fixture_html("Results.html.gz").replace(
        '<td class="r"><span class="min961"></span></td> <td class="r"><span class="min961"></span></td> </tr>',
        '<td class="r"><span class="min961">12.5<span class="min961"> ±80</span></span></td> '
        '<td class="r"><span class="min961">-3.0<span class="min961"> ±70</span></span></td> </tr>',
        1,
    )
    res2 = daily.run_daily(
        ClubEloTransport(
            FakeSession(_answers(**{
                "/Results": gzip_response(final_html),
                "/Fixtures": _live_fixtures(),
            })),
            min_interval=0,
            retry_pause=0,
            sleep=no_sleep,
        ),
        store,
        hist_store,
        sleep=no_sleep,
        results_retries=0,
        new_slugs_limit=0,
        batch_id="e2e-day2",
    )
    assert daily.exit_code(res2) == 0
    assert store.snapshot_counts(RATING_DATE) == (1741, 1741)
    updated_rows = daily_writer.scan_table(
        "bronze",
        daily.RESULT_TABLE,
        row_filter={"match_date": date(2026, 9, 22)},
    ).to_pylist()
    target_row = next(
        r for r in updated_rows
        if r["home_key"] == "audax-italiano" and r["away_key"] == "colo-colo"
    )
    assert target_row["is_final"] is True and target_row["game_delta"] == 12.5
    assert daily_writer.scan_table("bronze", daily.RESULT_TABLE).num_rows == 63

    # Repeat on RATING_DATE skips /Results and replaces snapshot partition cleanly.
    res3 = daily.run_daily(
        ClubEloTransport(
            FakeSession(_answers(**{"/Fixtures": _live_fixtures()})),
            min_interval=0,
            retry_pause=0,
            sleep=no_sleep,
        ),
        store,
        hist_store,
        sleep=no_sleep,
        results_retries=0,
        new_slugs_limit=10,
        batch_id="e2e-day2-repeat",
    )
    assert daily.exit_code(res3) == 0
    assert res3["same_date"] is True and res3["results_skipped"] is True

    # Every snapshot on all 7 ClubElo tables carries dpf.source='clubelo'.
    for tbl_name in (
        daily.SNAPSHOT_TABLE,
        daily.RESULT_TABLE,
        daily.FIXTURE_TABLE,
        *history.WRITE_ORDER,
    ):
        snaps = daily_writer.load_table("bronze", tbl_name).snapshots()
        assert snaps, tbl_name
        for snap in snaps:
            assert snap.summary.additional_properties["dpf.source"] == "clubelo", (tbl_name, snap)


@pytest.mark.parametrize("day", ["20261012", "20261021", "20261027"])
def test_external_results_allow_snapshot_and_merge_on_own_dates(day):
    from tests.unit.scrapers.clubelo_fakes import external_results_html

    html = external_results_html(day)
    store = MemoryDailyStore()
    result, store, hist, *_ = _run(
        _answers(**{"/Results": gzip_response(html)}), store=store, open_slugs=[])
    assert result["written"] is True and daily.exit_code(result) == 0
    assert list(store.snapshot) == [RATING_DATE]
    results_date = date.fromisoformat(result["results_rating_date"])
    assert results_date == datetime.strptime(day, "%Y%m%d").date()
    assert {r["rating_date"] for r in store.results.values()} == {results_date}
    assert [r["page"] for r in hist.rows(history.RAW_TABLE)] == ["/Ranking", "/Results", "/Fixtures"]
    external = next(r for r in store.results.values() if r["home_key"].startswith("~:")
                    or r["away_key"].startswith("~:"))
    key = tuple(external[k] for k in daily.RESULT_KEYS)
    count = len(store.results)
    # Results is newer than Ranking, so the next run fetches and merges it again.
    changed = html.replace('>2-3<', '>2-4<') if day == "20261027" else html
    again, *_ = _run(_answers(**{"/Results": gzip_response(changed)}),
                    store=store, open_slugs=[])
    assert again["written"] is True and len(store.results) == count
    assert tuple(store.results[key][k] for k in daily.RESULT_KEYS) == key
    if day == "20261027":
        assert store.results[key]["ft"] == "2-4"


def test_external_results_unknown_markup_prevents_all_parsed_writes():
    from tests.unit.scrapers.clubelo_fakes import external_results_html

    html = external_results_html("20261027").replace('>CON<', '> <')
    result, store, hist, *_ = _run(_answers(**{"/Results": gzip_response(html)}))
    assert result["written"] is False and result["check"].startswith("C3 result team")
    assert store.snapshot == {} and store.results == {}
    assert [r["page"] for r in hist.rows(history.RAW_TABLE)] == ["/Ranking", "/Results"]


def test_same_date_refetches_fixtures_while_none_are_stored():
    # 01.11: the first fetch of the date got the page without its match table
    # (0 rows); the next run of the same date fetches /Fixtures again
    day = date(2026, 10, 30)
    ranking = lambda: _ranking_with_date("2026-10-30")
    results = lambda: _results_with_date("2026-10-30")
    store = MemoryDailyStore()
    # the default /Fixtures is the empty page of 24.09
    first, *_ = _run(_answers(**{"/Ranking": ranking(), "/Results": results()}), store=store)
    assert first["fixtures_rows"] == 0 and day not in store.fixtures
    result, store, _, session, *_ = _run(
        _answers(**{"/Ranking": ranking(), "/Fixtures": _live_fixtures()}), store=store)
    assert [c["path"] for c in session.calls] == ["/Ranking", "/Fixtures"]
    assert result["results_skipped"] is True and daily.exit_code(result) == 0
    assert result["fixtures_rows"] == 50 and len(store.fixtures[day]) == 50
    # stored now: the third run of the date fetches /Ranking only
    result, store, _, session, *_ = _run(
        _answers(**{"/Ranking": ranking(), "/Fixtures": _live_fixtures()}), store=store)
    assert [c["path"] for c in session.calls] == ["/Ranking"]
    assert result["fixtures_raw"] is False and len(store.fixtures[day]) == 50


def test_fixtures_presence_check_failure_never_reddens_the_run(caplog):
    store = MemoryDailyStore()
    _run(store=store)
    store.fixtures_present = MagicMock(side_effect=RuntimeError("trino down"))
    result, *_ = _run(store=store)
    assert daily.exit_code(result) == 0 and result["written"] is True
    assert "trino down" in result["fixtures_error"]


def test_store_fixtures_present_by_rating_date():
    writer = MagicMock()
    writer.scan_keys.return_value = pa.table({"rating_date": pa.array([RATING_DATE], type=pa.date32())})
    assert daily.IcebergDailyStore(writer).fixtures_present(RATING_DATE) is True
    writer.scan_keys.assert_called_once_with(
        "bronze", "clubelo_fixture", ("rating_date",), scope_filter={"rating_date": RATING_DATE}
    )
    writer.scan_keys.return_value = pa.table({"rating_date": pa.array([], type=pa.date32())})
    assert daily.IcebergDailyStore(writer).fixtures_present(RATING_DATE) is False


def test_snapshot_counts_window_scan_and_idempotent_replace_on_sqlcatalog(tmp_path):
    """snapshot_counts uses bounded window scan and replace_snapshot ignores fetched_at."""
    from datetime import timedelta
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.clubelo.iceberg_writer import ClubEloIcebergWriter

    warehouse = tmp_path / "wh"
    warehouse.mkdir()
    cat_db = tmp_path / "cat.db"
    writer = ClubEloIcebergWriter(
        catalog_factory=lambda: SqlCatalog("win", uri=f"sqlite:///{cat_db}", warehouse=warehouse.as_uri()),
    )
    store = daily.IcebergDailyStore(writer)
    store.ensure_tables()

    def _snap_row(rdate, elo=1900, fetched=T0):
        return {
            "rating_date": rdate,
            "page_created_at": T0,
            "fetched_at": fetched,
            "club_key": "Arsenal",
            "slug": "Arsenal",
            "name": "Arsenal",
            "country": "ENG",
            "level": 1,
            "level_group": "Level 1",
            "level_section": "England",
            "rank": 1,
            "elo": elo,
            "elo_precise": 1900.1,
            "golo": 2.0,
            "elo_delta_1d_raw": "+0.00",
            "is_provisional": False,
            "model_version": "web-2026",
            "_source": "clubelo_html",
            "_ingested_at": fetched,
            "_batch_id": f"b-{fetched.isoformat()}",
        }

    old_date = date(2026, 9, 1)
    recent_date = date(2026, 9, 21)
    store.replace_snapshot(old_date, [_snap_row(old_date)])
    snaps_1 = len(writer.load_table("bronze", daily.SNAPSHOT_TABLE).snapshots())

    # Same data with newer fetched_at must be skipped idempotently (0 new snapshots).
    store.replace_snapshot(old_date, [_snap_row(old_date, fetched=T0 + timedelta(hours=4))])
    assert len(writer.load_table("bronze", daily.SNAPSHOT_TABLE).snapshots()) == snaps_1

    # Changed Elo on same date must commit a replacement.
    store.replace_snapshot(old_date, [_snap_row(old_date, elo=1905, fetched=T0 + timedelta(hours=8))])
    assert len(writer.load_table("bronze", daily.SNAPSHOT_TABLE).snapshots()) > snaps_1

    # Window misses old_date (> 14 days ago), so fallback scan_keys finds it.
    with patch.object(writer, "scan_keys", wraps=writer.scan_keys) as spy_scan:
        assert store.snapshot_counts(recent_date) == (None, 1)
        assert spy_scan.call_count == 1

    # Once recent_date and RATING_DATE are stored, bounded window finds (1, 1) without scan_keys.
    store.replace_snapshot(recent_date, [_snap_row(recent_date)])
    store.replace_snapshot(RATING_DATE, [_snap_row(RATING_DATE)])
    with patch.object(writer, "scan_keys", wraps=writer.scan_keys) as spy_scan:
        assert store.snapshot_counts(RATING_DATE) == (1, 1)
        spy_scan.assert_not_called()
