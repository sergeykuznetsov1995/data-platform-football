"""Offline Zero-Trino PyIceberg unit tests on real SqlCatalog for ESPN (#2730).

Covers:
1. EspnIcebergWriter backend configuration & additive schema evolution on SqlCatalog.
2. Grouped writes across all 5 native Bronze tables (espn_match, espn_team_stats,
   espn_match_lineup, espn_match_events, espn_plays), children-before-marker fencing,
   sibling preservation, summary=None child replacement, carry_deep_rows retention,
   and 0-snapshot idempotency on repeat.
3. All 8 ops manifest/state/journal tables (espn_history_queue_v1, espn_depth_v1,
   espn_deep_retry_v1, espn_deep_player_retry_v1, espn_recheck_v1,
   espn_wave_tournament_v1 with DayTransform, espn_request_journal_v1,
   espn_http_attempt_v1) via PyIceberg append / replace_scope / upsert_scope / scan_keys.
4. Exact SQL 3-valued NULL parity of recheck.plan_recheck against DuckDB SQL.
5. End-to-end wave + grouped_wave, history + deep (including _qual duplicate retake),
   and reparse_raw (--write) with Trino completely blocked (0 Trino calls).
"""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import schema_to_pyarrow

import scrapers.base.trino_manager as base_trino
from scrapers.espn import (
    attempts,
    bronze_schema,
    bronze_writer,
    deep,
    deep_schema,
    deep_store,
    editions_store,
    grouped_wave,
    history,
    journal,
    recheck,
    reparse_raw,
    trino_manager,
    urls,
    wave,
    wave_log,
)
from scrapers.espn.bronze_rows import MatchPayload, RawRef
from scrapers.espn.denominator import Denominator, load_denominator
from scrapers.espn.editions import EditionState
from scrapers.espn.transport_contracts import EndpointType, RequestLedgerEntry
from scrapers.espn.trino_manager import EspnIcebergWriter, EspnTrinoTableManager
from tests.unit.scrapers.test_espn_history import (
    ENG_2015_PAGES,
    HistoryClient,
    _denominator_with,
    _summary_as,
)
from tests.unit.scrapers.test_espn_probes import PROBES, _parse
from tests.unit.scrapers.test_espn_reparse_raw import corpus as build_reparse_corpus
from tests.unit.scrapers.test_espn_wave import (
    NOW,
    SLUGS,
    SUMMARIES,
    TODAY,
    YESTERDAY,
    FakeClient,
    _day,
    _event,
    _req_key,
    _rows,
)

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def forbid_trino_connections(monkeypatch):
    """Fail immediately if any code attempts to open a Trino connection."""

    def forbidden(*args, **kwargs):
        raise AssertionError("Trino connection is forbidden in zero-Trino PyIceberg tests")

    monkeypatch.setattr(EspnTrinoTableManager, "_create_connection", forbidden)
    if hasattr(base_trino, "trino") and hasattr(base_trino.trino, "dbapi"):
        monkeypatch.setattr(base_trino.trino.dbapi, "connect", forbidden)


def _sql_catalog_factory(tmp_path: Path, subdir: str = "iceberg"):
    base_dir = tmp_path / subdir
    warehouse = base_dir / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = base_dir / "catalog.db"

    def factory():
        return SqlCatalog(
            "test_espn_pyiceberg",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )

    return factory


def _make_writer(tmp_path: Path, subdir: str = "iceberg") -> EspnIcebergWriter:
    writer = EspnIcebergWriter(
        catalog_factory=_sql_catalog_factory(tmp_path, subdir=subdir),
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )
    bronze_schema.ensure_bronze_tables(writer)
    return writer


def _match_payload(
    event_id: int,
    sha: str,
    *,
    slug: str = "eng.1",
    year: int = 2020,
    fixture: str = "summary_eng1_2020.json",
    summary: bool = True,
) -> MatchPayload:
    event, parsed = _parse(fixture)
    raw = RawRef(f"s3://raw/{sha}", sha * 32, datetime(2026, 9, 25, 10, 0))
    sched = replace(
        event,
        competition_slug=slug,
        source_season_year=year,
        event_id=event_id,
        game_id=event_id,
        league_id=slug,
        season=str(year),
    )
    sum_res = replace(parsed, event_id=event_id) if summary else None
    return MatchPayload(sched, sum_res, raw)


def _snapshot_counts(writer: EspnIcebergWriter, database: str, tables: tuple[str, ...]) -> dict[str, int]:
    return {
        tbl: len(list(writer.pyiceberg_writer.load_table(database, tbl).snapshots()))
        for tbl in tables
    }


def test_espn_iceberg_writer_config_and_additive_schema_evolution(tmp_path, monkeypatch):
    monkeypatch.delenv("ESPN_BRONZE_WRITER", raising=False)
    assert trino_manager.espn_bronze_writer_backend() == "pyiceberg"
    monkeypatch.setenv("ESPN_BRONZE_WRITER", "trino")
    assert trino_manager.espn_bronze_writer_backend() == "trino"
    monkeypatch.setenv("ESPN_BRONZE_WRITER", "invalid")
    with pytest.raises(ValueError, match="Unsupported ESPN_BRONZE_WRITER"):
        trino_manager.espn_bronze_writer_backend()
    monkeypatch.delenv("ESPN_BRONZE_WRITER", raising=False)

    with pytest.raises(ValueError, match="Unsupported bronze_writer_backend"):
        EspnIcebergWriter(bronze_writer_backend="bogus")

    factory = _sql_catalog_factory(tmp_path)
    writer = EspnIcebergWriter(catalog_factory=factory)
    assert writer.uses_pyiceberg is True
    assert writer.connection is writer

    # Seed an older bronze.espn_match table lacking the last 3 columns, write 1 row, then evolve.
    full_match_schema = bronze_schema.MATCH_SCHEMA
    older_schema = pa.schema(list(full_match_schema)[:-3])
    writer.pyiceberg_writer.ensure_table(
        "bronze",
        "espn_match",
        older_schema,
        partition_columns=("competition_slug", "season_year"),
    )
    seed_row = {f.name: None for f in older_schema}
    seed_row.update(
        competition_slug="eng.1",
        season_year=2020,
        event_id=999,
        status="STATUS_SCHEDULED",
        _source="espn",
    )
    writer.pyiceberg_writer.commit_batch(
        [seed_row],
        trino_manager.WriteSpec(
            database="bronze",
            table="espn_match",
            mode="upsert_scope",
            natural_key=("competition_slug", "season_year", "event_id"),
            scope_filter={"competition_slug": "eng.1", "season_year": 2020},
            source="espn",
        ),
    )

    bronze_schema.ensure_bronze_tables(writer)

    evolved = writer.pyiceberg_writer.load_table("bronze", "espn_match")
    assert schema_to_pyarrow(evolved.schema()).names == full_match_schema.names
    rows = writer.pyiceberg_writer.scan_table("bronze", "espn_match").to_pylist()
    assert len(rows) == 1 and rows[0]["event_id"] == 999
    assert rows[0]["parser_version"] is None


def test_grouped_write_all_5_tables_fencing_deep_carry_and_idempotency(tmp_path):
    writer = _make_writer(tmp_path)
    pyw = writer.pyiceberg_writer
    all_5 = (
        "espn_match",
        "espn_match_lineup",
        "espn_team_stats",
        "espn_match_events",
        "espn_plays",
    )

    # 1. Grouped write across 3 tournament-seasons (eng.1:2020, ger.2:2016, uefa.champions:2010)
    b_eng = bronze_writer.TournamentBatch(
        "eng.1",
        2020,
        [
            _match_payload(1, "aa", slug="eng.1", year=2020, fixture="summary_eng1_2020.json"),
            _match_payload(2, "ab", slug="eng.1", year=2020, fixture="summary_eng1_2020.json"),
            _match_payload(3, "ac", slug="eng.1", year=2020, fixture="summary_eng1_2020.json"),
        ],
    )
    b_ger = bronze_writer.TournamentBatch(
        "ger.2",
        2016,
        [_match_payload(10, "ba", slug="ger.2", year=2016, fixture="summary_ger2_2016.json")],
    )
    b_ucl = bronze_writer.TournamentBatch(
        "uefa.champions",
        2010,
        [_match_payload(20, "ca", slug="uefa.champions", year=2010, fixture="summary_ucl_2010.json")],
    )

    receipts_1 = bronze_writer.write_ready_batches([b_eng, b_ger, b_ucl], trino=writer)
    assert set(receipts_1) == {("eng.1", 2020), ("ger.2", 2016), ("uefa.champions", 2010)}
    first_eng_batch_id = receipts_1[("eng.1", 2020)].batch_id

    # 2. Publish deep Stage 1 (espn_plays + espn_team_stats + espn_match) & Stage 2 (players) for match 2
    sample_payload = b_eng.matches[1]
    raw = sample_payload.raw
    teams = {
        row.team_id: (
            {"splits": {"categories": [{"name": "general", "stats": [{"name": "expectedGoals", "value": 0.5}]}]}},
            raw,
        )
        for row in sample_payload.summary.matchsheet
    }
    plays = [({"id": str(i + 1), "expectedGoals": 0.0}, raw) for i in range(1000)]
    assert deep.publish_deep(
        trino=writer,
        slug="eng.1",
        year=2020,
        event_id=2,
        plays=plays,
        teams=teams,
        manifest=[{"raw_uri": raw.raw_uri}],
        has_xg=True,
    )
    rosters = {}
    players = {}
    for row in sample_payload.summary.lineup:
        played = bool(row.starter or row.subbed_in)
        rosters.setdefault(row.team_id, {})[row.athlete_id] = played
        if played:
            players[(row.team_id, row.athlete_id)] = (
                {"splits": {"categories": [{"name": "general", "stats": [{"name": "touches", "value": 45.0}]}]}},
                {"athlete_id": row.athlete_id, "raw_uri": raw.raw_uri},
            )
    assert deep.publish_players_batch(
        trino=writer,
        slug="eng.1",
        year=2020,
        items=[(2, rosters, players, [{"team_id": tid} for tid in rosters], True, False)],
    ) == (1, 0)

    # 3. Idempotent repeat: repeating the exact batches + deep writes 0 new snapshots!
    snaps_before = _snapshot_counts(writer, "bronze", all_5)
    bronze_writer.write_ready_batches([b_eng, b_ger, b_ucl], trino=writer)
    assert not deep.publish_deep(
        trino=writer,
        slug="eng.1",
        year=2020,
        event_id=2,
        plays=plays,
        teams=teams,
        manifest=[{"raw_uri": raw.raw_uri}],
        has_xg=True,
    )
    assert _snapshot_counts(writer, "bronze", all_5) == snaps_before

    # 4. Partial update in eng.1:2020:
    # - match 1 untouched (must keep original _batch_id and all children)
    # - match 2 rewritten with new sha (must preserve deep_state='completed', first_published_at, deep_stats_json, plays)
    # - match 3 rewritten with summary=False (its children must be removed!)
    # - match 4 added
    match2_before = next(
        r for r in pyw.scan_table("bronze", "espn_match", row_filter={"competition_slug": "eng.1", "season_year": 2020}).to_pylist()
        if r["event_id"] == 2
    )
    b_eng_2 = bronze_writer.TournamentBatch(
        "eng.1",
        2020,
        [
            _match_payload(2, "dd", slug="eng.1", year=2020),
            _match_payload(3, "de", slug="eng.1", year=2020, summary=False),
            _match_payload(4, "df", slug="eng.1", year=2020),
        ],
    )
    receipts_2 = bronze_writer.write_ready_batches([b_eng_2], trino=writer)
    second_eng_batch_id = receipts_2[("eng.1", 2020)].batch_id

    eng_matches = {
        r["event_id"]: r
        for r in pyw.scan_table(
            "bronze", "espn_match", row_filter={"competition_slug": "eng.1", "season_year": 2020}
        ).to_pylist()
    }
    assert sorted(eng_matches) == [1, 2, 3, 4]
    assert eng_matches[1]["_batch_id"] == first_eng_batch_id
    assert eng_matches[2]["_batch_id"] == second_eng_batch_id
    assert eng_matches[2]["deep_state"] == "completed"
    assert eng_matches[2]["first_published_at"] == match2_before["first_published_at"]
    assert eng_matches[3]["lineup_state"] == "pending"

    eng_lineups = pyw.scan_table(
        "bronze", "espn_match_lineup", row_filter={"competition_slug": "eng.1", "season_year": 2020}
    ).to_pylist()
    assert Counter(r["event_id"] for r in eng_lineups) == {1: 40, 2: 40, 4: 40}
    assert any(r["deep_stats_json"] is not None for r in eng_lineups if r["event_id"] == 2)

    eng_events = pyw.scan_table(
        "bronze", "espn_match_events", row_filter={"competition_slug": "eng.1", "season_year": 2020}
    ).to_pylist()
    assert 3 not in {r["event_id"] for r in eng_events}
    assert pyw.scan_table("bronze", "espn_plays").num_rows == 1000
    # Neighbor editions ger.2 and uefa.champions untouched
    assert pyw.scan_table("bronze", "espn_match", row_filter={"competition_slug": "ger.2"}).num_rows == 1
    assert pyw.scan_table("bronze", "espn_match", row_filter={"competition_slug": "uefa.champions"}).num_rows == 1

    # 5. Children-before-marker fencing: failing espn_match commit leaves old match marker intact
    orig_commit = pyw.commit_batch

    def fail_on_match(rows, spec):
        if spec.table == "espn_match":
            raise RuntimeError("simulated espn_match marker failure")
        return orig_commit(rows, spec)

    pyw.commit_batch = fail_on_match
    try:
        with pytest.raises(RuntimeError, match="simulated espn_match marker failure"):
            bronze_writer.write_tournament_batch(
                bronze_writer.TournamentBatch("eng.1", 2020, [_match_payload(5, "ee")]),
                trino=writer,
            )
    finally:
        pyw.commit_batch = orig_commit

    assert 5 not in {
        r["event_id"]
        for r in pyw.scan_table("bronze", "espn_match", row_filter={"competition_slug": "eng.1"}).to_pylist()
    }


def test_ops_manifests_queue_depths_retries_journals_and_attempts_on_sql_catalog(tmp_path):
    writer = _make_writer(tmp_path)
    conn = writer.connection
    now = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)

    # 1. History queue: upsert, drop+expand, and append_run_row isolation
    history.ensure_queue_table(conn)
    assert journal.ops_table_exists(conn, "espn_history_queue_v1") is True
    assert journal.ops_table_exists(conn, "nonexistent_ops_table") is False

    q_inv = history.QueueRow("eng.1", 0, 0, history.DONE, matches=2, updated_at=now, run_id="r1")
    q_season = history.QueueRow("eng.1", 2015, 0, history.PENDING, updated_at=now, run_id="r1")
    q_other = history.QueueRow("esp.1", 2019, 1, history.LISTED, matches=380, done=40, updated_at=now, run_id="r1")
    history.save_rows(conn, [q_inv, q_season, q_other])
    history.append_run_row(
        conn,
        history.QueueRow(history.RUN_ROW, 0, 0, history.BUDGET, matches=40, done=1, updated_at=now, run_id="r1"),
    )

    loaded = history.load_queue(conn)
    assert set(loaded) == {("eng.1", 0, 0), ("eng.1", 2015, 0), ("esp.1", 2019, 1)}

    # Expand (eng.1, 2015, 0) -> drop (eng.1, 2015, 0), insert types 1 & 2; (run) row must survive!
    q_t1 = history.QueueRow("eng.1", 2015, 1, history.PENDING, updated_at=now, run_id="r2")
    q_t2 = history.QueueRow("eng.1", 2015, 2, history.PENDING, updated_at=now, run_id="r2")
    history.save_rows(conn, [q_t1, q_t2], drop=[("eng.1", 2015, 0)])
    history.append_run_row(
        conn,
        history.QueueRow(history.RUN_ROW, 0, 0, history.IDLE, matches=80, done=2, updated_at=now + timedelta(minutes=30), run_id="r2"),
    )

    loaded_after = history.load_queue(conn)
    assert set(loaded_after) == {
        ("eng.1", 0, 0),
        ("eng.1", 2015, 1),
        ("eng.1", 2015, 2),
        ("esp.1", 2019, 1),
    }
    all_queue_rows = writer.pyiceberg_writer.scan_table("ops", "espn_history_queue_v1").to_pylist()
    run_rows = [r for r in all_queue_rows if r["slug"] == history.RUN_ROW]
    assert [r["run_id"] for r in sorted(run_rows, key=lambda x: x["run_id"])] == ["r1", "r2"]

    # 2. Depth registry & retry manifests
    deep_store.ensure_depth_table(conn)
    d1 = deep_store.Depth("eng.1", 2026, 1420, "full", True, 101, now.replace(tzinfo=None), "[]", None)
    d2 = deep_store.Depth("ger.2", 2026, 18, "light", False, 202, now.replace(tzinfo=None), "[]", None)
    deep_store.save_depths(conn, [d1, d2])
    assert deep_store.load_depth(writer, "eng.1", 2026) == d1
    assert deep_store.load_depths(writer, [("eng.1", 2026), ("ger.2", 2026), ("missing.1", 2026)]) == {
        ("eng.1", 2026): d1,
        ("ger.2", 2026): d2,
        ("missing.1", 2026): None,
    }

    ra1 = (now + timedelta(hours=6)).replace(tzinfo=None)
    ra2 = (now + timedelta(hours=12)).replace(tzinfo=None)
    deep_store.save_retries(conn, [("eng.1", 2026, 10, ra1), ("eng.1", 2026, 11, ra2)], deep_store.RETRY_TABLE)
    assert deep_store.load_retries(writer, "eng.1", 2026, deep_store.RETRY_TABLE) == {10: ra1, 11: ra2}
    # Clear retry 10, keep 11, then clear 11
    deep_store.save_retries(conn, [("eng.1", 2026, 10, None)], deep_store.RETRY_TABLE)
    assert deep_store.load_retries_for_editions(writer, [("eng.1", 2026)], deep_store.RETRY_TABLE) == {
        ("eng.1", 2026): {11: ra2}
    }
    deep_store.save_retries(conn, [("eng.1", 2026, 11, None)], deep_store.RETRY_TABLE)
    assert deep_store.load_retries(writer, "eng.1", 2026, deep_store.RETRY_TABLE) == {}

    # 3. Recheck journal, wave_log (DayTransform), request journal, and HTTP attempts
    recheck.ensure_recheck_table(conn)
    r_failed = recheck.recheck_row(
        checked_at=now, run_id="r1", slug="eng.1", season_year=2026,
        event_id=555, kind=recheck.RECHECK, before={"lineup": 0}, after=None, outcome=recheck.FAILED,
    )
    r_filled = recheck.recheck_row(
        checked_at=now, run_id="r2", slug="eng.1", season_year=2026,
        event_id=555, kind=recheck.RECHECK, before={"lineup": 0}, after={"lineup": 22}, outcome=recheck.FILLED,
    )
    assert recheck.flush_rechecks(conn, [r_failed, r_filled]) == 2
    assert recheck.journalled(writer, "eng.1", 2026, {555: recheck.RECHECK}) == {555: recheck.FILLED}
    assert grouped_wave._journalled(writer, {("eng.1", 2026): {555: recheck.RECHECK}}) == {
        ("eng.1", 2026): {555: recheck.FILLED}
    }

    wave_log.ensure_wave_log_table(conn)
    wl_tbl = writer.pyiceberg_writer.load_table("ops", "espn_wave_tournament_v1")
    assert [(pf.name, str(pf.transform)) for pf in wl_tbl.spec().fields] == [("wave_started_at_day", "day")]
    outcomes = [{"slug": "eng.1", "season_year": 2026, "state": "green", "matches": 2, "first_error": None}]
    summary = wave.summarize_wave(outcomes, [])
    w_rows = wave_log.wave_log_rows(outcomes, [], summary, run_id="w1", started_at=now, finished_at=now)
    assert wave_log.write_wave_log(conn, w_rows) == 2
    assert writer.pyiceberg_writer.scan_table("ops", "espn_wave_tournament_v1").num_rows == 2

    journal.ensure_journal_table(conn)
    entry = RequestLedgerEntry(
        requested_at="2026-12-19T10:00:00+00:00",
        url_fingerprint="fp-1",
        endpoint=EndpointType.SUMMARY,
        host="site.web.api.espn.com",
        transport_origin="https://site.web.api.espn.com",
        lane="live",
        step=0,
        attempts=1,
        status=200,
        origin_attempts=(("https://site.web.api.espn.com", 200),),
        direct_bytes=2048,
        proxy_bytes=0,
        content_encoding="gzip",
        latency_ms=15.0,
        disposition="success",
        error=None,
        raw_uri="s3://football/raw/espn/x",
        content_hash="a" * 64,
    )
    assert journal.flush_journal(conn, journal.journal_rows([entry], run_id="w1", task_id="plan_wave")) == 1
    assert writer.pyiceberg_writer.scan_table("ops", "espn_request_journal_v1").num_rows == 1

    # AttemptJournal incomplete -> complete upsert by attempt_id
    aj = attempts.AttemptJournal(tmp_path / "attempts.sqlite3")
    aid = aj.begin(
        run_id="run-a",
        task_id="task-a",
        requested_at=now,
        origin="https://site.web.api.espn.com",
        endpoint="summary",
        lane="live",
        step=0,
    )
    assert aj.flush(conn, lane="live", measured=False) == 1
    att_rows_1 = writer.pyiceberg_writer.scan_table("ops", "espn_http_attempt_v1").to_pylist()
    assert len(att_rows_1) == 1 and att_rows_1[0]["complete"] is False

    aj.finish(aid, status=200, timeout=False, http_ms=33.5, direct_bytes=4096)
    assert aj.flush(conn, lane="live", measured=False) == 1
    att_rows_2 = writer.pyiceberg_writer.scan_table("ops", "espn_http_attempt_v1").to_pylist()
    assert len(att_rows_2) == 1
    assert att_rows_2[0]["attempt_id"] == aid
    assert att_rows_2[0]["complete"] is True and att_rows_2[0]["status"] == 200
    assert aj.flush(conn, lane="live", measured=False) == 0


def test_recheck_candidates_sql_parity_on_sql_catalog(tmp_path):
    """22-row edge-case matrix produces identical candidates in PyIceberg and DuckDB SQL."""
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")

    writer = _make_writer(tmp_path)
    now = datetime(2026, 11, 20, tzinfo=timezone.utc)
    midnight = now.replace(tzinfo=None)
    day = timedelta(days=1)
    tick = timedelta(microseconds=1)

    def make_row(
        slug,
        event,
        age,
        *,
        published=None,
        lineup="captured",
        team_stats="captured",
        disposition="valid",
        year=2026,
        played=True,
        checked=None,
    ):
        base = {f.name: None for f in bronze_schema.MATCH_SCHEMA}
        base.update(
            competition_slug=slug,
            season_year=year,
            event_id=event,
            kickoff=midnight - age,
            played_final=played,
            lineup_state=lineup,
            team_stats_state=team_stats,
            events_state="captured",
            disposition=disposition,
            rechecked_at=checked,
            first_published_at=midnight - published if published is not None else None,
            _source="espn",
        )
        return base

    matrix = [
        make_row("a", 100, 10 * day, published=day, lineup="absent"),
        make_row("a", 101, 30 * day, year=2025),
        make_row("a", 120, 0 * day, published=3 * day, lineup="absent"),
        make_row("a", 140, 8 * day, published=day, lineup="pending", disposition="valid_empty"),
        make_row("a", 160, 8 * day, published=day, played=False, lineup="absent"),
        make_row("a", 161, 30 * day + tick, lineup="absent"),
        make_row("b", 201, 7 * day, disposition="lineup_anomaly"),
        make_row("b", 202, 7 * day - tick, disposition="valid_empty"),
        make_row("b", 203, 10 * day + tick, disposition="valid_empty"),
        make_row("b", 204, 8 * day, disposition="valid_empty", checked=midnight),
        make_row("b", 205, 8 * day, disposition="valid_empty", lineup=None),
        make_row(None, 220, 8 * day, disposition="valid_empty", published=day),
        make_row("c", 300, 12 * day, published=2 * day),
        make_row("c", 320, 12 * day, published=2 * day - tick),
        make_row("c", 340, 12 * day, published=4 * day),
        make_row("c", 360, 12 * day, published=4 * day - tick),
        make_row("c", 380, 12 * day, published=day - tick),
        make_row("c", 400, 12 * day, published=3 * day - tick),
        make_row("c", 401, 12 * day, published=day),
        make_row("d", 501, 8 * day, team_stats="absent"),
        make_row("d", 502, 20 * day, team_stats=None),
        make_row("d", 503, 20 * day),
    ]

    # Append all 22 rows (including the synthetic slug=None edge row) directly to SqlCatalog
    writer.pyiceberg_writer.commit_batch(
        matrix,
        trino_manager.WriteSpec(
            database="bronze",
            table="espn_match",
            mode="append",
            natural_key=(),
            scope_filter={},
            source="espn",
        ),
    )

    with duckdb.connect(":memory:") as db:
        db.execute("ATTACH ':memory:' AS iceberg")
        db.execute("CREATE SCHEMA iceberg.bronze")
        db.execute(
            """CREATE TABLE iceberg.bronze.espn_match (
            competition_slug varchar, season_year integer, event_id bigint, kickoff timestamp,
            played_final boolean, lineup_state varchar, team_stats_state varchar, events_state varchar,
            disposition varchar, rechecked_at timestamp, first_published_at timestamp)"""
        )
        db.executemany(
            "INSERT INTO iceberg.bronze.espn_match VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    r["competition_slug"],
                    r["season_year"],
                    r["event_id"],
                    r["kickoff"],
                    r["played_final"],
                    r["lineup_state"],
                    r["team_stats_state"],
                    r["events_state"],
                    r["disposition"],
                    r["rechecked_at"],
                    r["first_published_at"],
                )
                for r in matrix
            ],
        )
        duck_sql = sqlglot.parse_one(recheck.build_candidates_sql(now), read="trino").sql(dialect="duckdb")
        sql_raw = db.execute(duck_sql).fetchall()

    py_raw = recheck.evaluate_recheck_candidates(matrix, now)
    assert Counter(py_raw) == Counter(sql_raw)
    assert recheck.plan_recheck(writer, now) == recheck.select_candidates(sql_raw)


def test_wave_and_grouped_wave_end_to_end_on_sql_catalog(tmp_path):
    writer = _make_writer(tmp_path)
    recheck.ensure_recheck_table(writer.connection)
    journal.ensure_journal_table(writer.connection)

    editions_path = tmp_path / "editions.json"
    editions = []
    responses: dict[str, bytes | Exception] = {}
    yesterday_events = []
    for slug in SLUGS:
        doc = json.loads((PROBES / SUMMARIES[slug]).read_bytes())
        year = int(doc["header"]["season"]["year"])
        event_id = int(doc["header"]["id"])
        editions.append(
            EditionState(slug, year, str(year), date(2026, 8, 1), date(2027, 5, 31), open=True)
        )
        yesterday_events.append(_event(slug, when="2026-09-24T19:00Z"))
        responses[_req_key(urls.summary(slug, event_id))] = (PROBES / SUMMARIES[slug]).read_bytes()

    editions_store.save(editions_path, editions_store.EditionsSnapshot(NOW, tuple(editions)))
    responses[_req_key(urls.all_scoreboard_day(YESTERDAY))] = _day(*yesterday_events)
    responses[_req_key(urls.all_scoreboard_day(TODAY))] = _day()
    client = FakeClient(responses)

    plan_1 = wave.plan_wave(
        client=client,
        trino=writer,
        rows=_rows(),
        state_path=editions_path,
        now=NOW,
        check_stale=True,
        check_recheck=True,
    )
    assert len(plan_1.works) == 3

    outcomes = grouped_wave.run_tournament_group(
        plan_1.works,
        client=client,
        trino=writer,
        conn=writer.connection,
        run_id="wave-1",
        task_id="run_tournament[0]",
    )
    assert [o.state for o in outcomes] == [wave.GREEN, wave.GREEN, wave.GREEN]
    assert writer.pyiceberg_writer.scan_table("bronze", "espn_match").num_rows == 3
    assert writer.pyiceberg_writer.scan_table("bronze", "espn_match_lineup").num_rows > 0
    assert writer.pyiceberg_writer.scan_table("bronze", "espn_team_stats").num_rows == 6
    assert writer.pyiceberg_writer.scan_table("bronze", "espn_match_events").num_rows > 0
    assert wave.bronze_edition_terminal(writer) == {
        "eng.1": {2020: True},
        "ger.2": {2016: True},
        "uefa.champions": {2010: True},
    }

    # Immediate repeat wave sees all matches already captured in SqlCatalog -> 0 planned works!
    plan_2 = wave.plan_wave(
        client=client,
        trino=writer,
        rows=_rows(),
        state_path=editions_path,
        now=NOW,
        check_stale=True,
        check_recheck=True,
    )
    assert plan_2.works == ()


def test_history_and_deep_end_to_end_on_sql_catalog_with_qual_retake(tmp_path):
    writer = _make_writer(tmp_path)
    history.ensure_queue_table(writer.connection)
    deep_store.ensure_depth_table(writer.connection)
    journal.ensure_journal_table(writer.connection)

    # Build a small 2-match closed eng.1:2015 season from recorded probes
    page1_doc = json.loads(ENG_2015_PAGES[0].read_bytes())
    two_items = page1_doc["items"][:2]
    eids = [int(item["$ref"].split("/events/")[1].split("?")[0]) for item in two_items]
    small_page = json.dumps(
        {"count": 2, "pageIndex": 1, "pageSize": 100, "pageCount": 1, "items": two_items}
    ).encode()

    # Pre-seed a qualifying match for eids[0] in eng.1_qual:2015 and a main owner for eids[1] in uefa.champions:2015
    qual_payload = _match_payload(eids[0], "11", slug="eng.1_qual", year=2015)
    owner_payload = _match_payload(eids[1], "22", slug="uefa.champions", year=2015)
    bronze_writer.write_ready_batches(
        [
            bronze_writer.TournamentBatch("eng.1_qual", 2015, [qual_payload]),
            bronze_writer.TournamentBatch("uefa.champions", 2015, [owner_payload]),
        ],
        trino=writer,
    )

    bodies = {
        _req_key(urls.league_seasons("eng.1", limit=100)): (PROBES / "seasons_eng1_limit100.json").read_bytes(),
        _req_key(urls.season("eng.1", 2015)): (PROBES / "season_eng1_2015.json").read_bytes(),
        _req_key(urls.type_events("eng.1", 2015, 1, 1, limit=100)): small_page,
        _req_key(urls.summary("eng.1", eids[0])): _summary_as("summary_eng1_2015_422285.json", eids[0], light=False),
        _req_key(urls.summary("eng.1", eids[1])): _summary_as("summary_eng1_2015_422285.json", eids[1], light=False),
    }
    client = HistoryClient(bodies)
    now = datetime(2026, 9, 28, 12, 0, tzinfo=timezone.utc)

    res = history.run_history(
        client=client,
        trino=writer,
        conn=writer.connection,
        denominator=load_denominator(),
        scope=(("eng.1", 2015),),
        run_id="hist-1",
        deadline=now + timedelta(minutes=10),
        now_fn=lambda: now,
    )
    assert res.reason == history.IDLE and res.matches == 2 and res.failed == 0

    q = history.load_queue(writer.connection)
    assert q[("eng.1", 2015, 1)].state == history.DONE

    # Verify _qual retake: eng.1_qual row now carries duplicate_of="eng.1:2015",
    # while eng.1's eids[1] carries duplicate_of="uefa.champions:2015".
    all_matches = {
        (r["competition_slug"], r["season_year"], r["event_id"]): r
        for r in writer.pyiceberg_writer.scan_table("bronze", "espn_match").to_pylist()
    }
    assert all_matches[("eng.1_qual", 2015, eids[0])]["duplicate_of"] == "eng.1:2015"
    assert all_matches[("eng.1", 2015, eids[0])]["duplicate_of"] is None
    assert all_matches[("eng.1", 2015, eids[1])]["duplicate_of"] == "uefa.champions:2015"

    # Now run deep.run_deep on SqlCatalog for eng.1 current_season_year=2015 (eids[0] is non-duplicate owner!)
    denom_2015 = Denominator({"eng.1": _denominator_with(**{"eng.1": 2015}).row("eng.1")})
    eng_match = all_matches[("eng.1", 2015, eids[0])]
    home_id, away_id = int(eng_match["home_team_id"]), int(eng_match["away_team_id"])
    plays_page_1 = json.dumps(
        {
            "count": 1000,
            "pageIndex": 1,
            "pageCount": 1,
            "items": [{"id": str(i + 1), "expectedGoals": 0.1 if i == 0 else 0.0} for i in range(1000)],
        }
    ).encode()
    team_stats_doc = json.dumps(
        {"splits": {"categories": [{"name": "general", "stats": [{"name": "expectedGoals", "value": 0.9}]}]}}
    ).encode()
    eng_lineups = [
        r
        for r in writer.pyiceberg_writer.scan_table(
            "bronze", "espn_match_lineup", row_filter={"competition_slug": "eng.1", "season_year": 2015}
        ).to_pylist()
        if r["event_id"] == eids[0]
    ]
    probe_entry = json.loads((PROBES / "core_roster_eng1_401879300_384.json").read_text())["entries"][0]
    deep_bodies: dict[str, bytes] = {
        _req_key(urls.plays("eng.1", eids[0], limit=1)): plays_page_1,
        _req_key(urls.plays("eng.1", eids[0], 1)): plays_page_1,
        _req_key(urls.team_statistics("eng.1", eids[0], home_id)): team_stats_doc,
        _req_key(urls.team_statistics("eng.1", eids[0], away_id)): team_stats_doc,
    }
    for tid in (home_id, away_id):
        t_players = [r for r in eng_lineups if r["team_id"] == tid]
        deep_bodies[_req_key(urls.roster("eng.1", eids[0], tid))] = json.dumps(
            {
                "entries": [
                    {
                        **probe_entry,
                        "playerId": r["athlete_id"],
                        "starter": r["starter"],
                        "subbedIn": {"didSub": r["subbed_in"]},
                        "subbedOut": {"didSub": r["subbed_out"]},
                    }
                    for r in t_players
                ]
            }
        ).encode()
        for r in t_players:
            if r["starter"] or r["subbed_in"]:
                p_doc = json.loads(
                    (PROBES / "core_player_statistics_eng1_401879300_384_241187.json").read_text()
                )
                p_doc["athlete"] = {
                    "$ref": f"http://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2015/athletes/{r['athlete_id']}?lang=en&region=us"
                }
                deep_bodies[_req_key(urls.player_statistics("eng.1", eids[0], tid, r["athlete_id"]))] = (
                    json.dumps(p_doc).encode()
                )

    deep_client = HistoryClient(deep_bodies)
    deep_client.gate = SimpleNamespace(
        lane="history",
        purpose="deep",
        state_path=tmp_path / "gate.json",
        admission_check=None,
        sleep_fn=None,
        snapshot=lambda: {},
    )
    deep_client.before_attempt = None
    deep_client.sleep_fn = None

    deep_report = deep.run_deep(
        client=deep_client,
        trino=writer,
        conn=writer.connection,
        denominator=denom_2015,
        run_id="deep-1",
        deadline=now + timedelta(minutes=5),
        stop_file=tmp_path / "history.off",
        now_fn=lambda: now,
    )
    assert deep_report["mapped"] == 1
    assert deep_report["completed"] == 1
    assert deep_report["players_completed"] == 1
    assert writer.pyiceberg_writer.scan_table("bronze", "espn_plays").num_rows == 1000
    assert deep_store.load_depth(writer, "eng.1", 2015).deep_level == "full"


def test_reparse_raw_end_to_end_and_cli_write_on_sql_catalog(tmp_path, monkeypatch):
    corpus_dir = tmp_path / "corpus"
    data, manifest, editions, store, add = build_reparse_corpus(corpus_dir)
    factory = _sql_catalog_factory(tmp_path, subdir="reparse_iceberg")
    writer = EspnIcebergWriter(catalog_factory=factory)

    # First write + idempotent repeat via CLI main(--write)
    monkeypatch.setattr(trino_manager, "EspnIcebergWriter", lambda: EspnIcebergWriter(catalog_factory=factory))
    monkeypatch.setattr(reparse_raw.EspnRawStore, "from_env", staticmethod(lambda: store))
    report_path = tmp_path / "reparse-report.json"
    reparse_raw.main(
        [
            "--manifest",
            str(manifest),
            "--editions",
            str(editions),
            "--write",
            "--code-sha",
            "a" * 40,
            "--report",
            str(report_path),
        ]
    )
    report_1 = json.loads(report_path.read_text(encoding="utf-8"))
    assert report_1["matches"][0]["outcome"] == "written"

    all_4 = tuple(bronze_schema.TABLES)
    snaps_1 = _snapshot_counts(writer, "bronze", all_4)
    report_2 = reparse_raw.run(
        manifest, editions, store=store, trino=writer, batch_size=1, code_sha="a" * 40
    )
    assert report_2["matches"][0]["outcome"] == "written"
    # Second replay with identical payload produces 0 new Iceberg snapshots
    assert _snapshot_counts(writer, "bronze", all_4) == snaps_1

    # Adding a degraded newer raw variant (missing commentary) is rejected by downgrade guard
    degraded = json.loads(json.dumps(data))
    degraded["commentary"] = []
    degraded["keyEvents"].append({"id": "k2", "text": "Extra key event"})
    add(degraded, "2026-08-20 00:00:00")
    report_3 = reparse_raw.run(
        manifest, editions, store=store, trino=writer, batch_size=1, code_sha="a" * 40
    )
    assert report_3["matches"][0]["outcome"] == "skipped"
    assert "downgrade_rejected" in report_3["matches"][0]["write_error"]


def test_live_debt_accepts_single_pass_generator_targets(tmp_path):
    writer = _make_writer(tmp_path, subdir="gen_debt")
    pyw = writer.pyiceberg_writer
    kickoff = NOW - timedelta(hours=24)
    row = bronze_writer.batch_rows(
        [_match_payload(777001, "aa")], stamp=bronze_writer._new_stamp()
    )[bronze_schema.MATCH_TABLE][0]
    row["competition_slug"] = "eng.1"
    row["season_year"] = 2025
    row["kickoff"] = kickoff.replace(tzinfo=None)
    row["first_published_at"] = None
    row["duplicate_of"] = None
    row["disposition"] = "complete"
    row["terminal_nonplayed"] = False
    row["status"] = "STATUS_FULL_TIME"
    pyw.commit_batch(
        [row],
        trino_manager.WriteSpec(
            database=bronze_schema.BRONZE_DATABASE,
            table=bronze_schema.MATCH_TABLE,
            mode="upsert_scope",
            natural_key=bronze_writer.FULL_NATURAL_KEYS[bronze_schema.MATCH_TABLE],
            scope_filter={"competition_slug": "eng.1", "season_year": 2025},
            source="espn",
        ),
    )

    assert len(wave.bronze_live_debt(writer, (s for s in ["eng.1"]), NOW)) == 1
    assert history.live_debt(writer, (s for s in ["eng.1"]), NOW) == 1
    debt, _, _, _ = history._load_type_match_state(
        writer, (s for s in ["eng.1"]), NOW, "eng.1", 2025, [777001]
    )
    assert debt == 1
    with pytest.raises(deep.LaneClosed):
        deep._load_deep_plan_pyiceberg(
            pyw, (s for s in ["eng.1"]), NOW, [("eng.1", 2025)], []
        )


def test_combine_or_expressions_handles_1500_editions_without_recursion_error(tmp_path):
    writer = _make_writer(tmp_path, subdir="wide_or")
    recheck.ensure_recheck_table(writer)
    bronze_writer.write_ready_batches(
        [
            bronze_writer.TournamentBatch(
                "eng.1", 2020, (_match_payload(401221001, "11"),)
            )
        ],
        trino=writer,
    )

    editions = [(f"league.{i}", 2020) for i in range(1500)]
    editions[750] = ("eng.1", 2020)
    summary = deep._load_team_stats_summary(writer, editions)
    assert 401221001 in summary[("eng.1", 2020)]

    scopes = {ed: {401221001} for ed in editions}
    stored = grouped_wave._stored_rows(writer, scopes)
    assert len(stored[("eng.1", 2020)]) == 1

    first_kind = sorted(recheck.KINDS)[0]
    kinds = {ed: {401221001: first_kind} for ed in editions}
    done = grouped_wave._journalled(writer, kinds)
    assert done[("eng.1", 2020)] == {}


def test_attempt_journal_pyiceberg_scopes_by_run_and_lane_and_falls_back_to_attempt_id(
    tmp_path, monkeypatch
):
    writer = _make_writer(tmp_path, subdir="attempts_scope")
    conn = writer.connection
    pyw = writer.pyiceberg_writer
    aj = attempts.AttemptJournal(tmp_path / "attempts.sqlite3")
    now = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)

    # Pre-seed a sibling row in the same lane with a different run_id to prove it stays untouched.
    sibling_id = aj.begin(
        run_id="run-existing",
        task_id="task-existing",
        requested_at=now,
        origin="https://site.web.api.espn.com",
        endpoint="summary",
        lane="live",
        step=0,
    )
    assert aj.flush(conn, lane="live", measured=False) == 1

    # Record:
    # - two rows sharing run_id="run-multi" on distinct lanes ("live" vs "history")
    # - one row with run_id=None and one row with run_id="" on lane="live"
    multi_live = aj.begin(
        run_id="run-multi",
        task_id="t1",
        requested_at=now,
        origin="https://site.web.api.espn.com",
        endpoint="summary",
        lane="live",
        step=0,
    )
    multi_hist = aj.begin(
        run_id="run-multi",
        task_id="t2",
        requested_at=now,
        origin="https://site.web.api.espn.com",
        endpoint="summary",
        lane="history",
        step=0,
    )
    no_run_none = aj.begin(
        run_id=None,
        task_id="t3",
        requested_at=now,
        origin="https://site.web.api.espn.com",
        endpoint="summary",
        lane="live",
        step=0,
    )
    no_run_empty = aj.begin(
        run_id="",
        task_id="t4",
        requested_at=now,
        origin="https://site.web.api.espn.com",
        endpoint="summary",
        lane="live",
        step=0,
    )

    recorded_scopes: list[dict[str, str]] = []
    orig_commit = pyw.commit_batch

    def spy_commit(rows, spec):
        if spec.table == attempts.ATTEMPT_TABLE_NAME:
            recorded_scopes.append(dict(spec.scope_filter))
        return orig_commit(rows, spec)

    monkeypatch.setattr(pyw, "commit_batch", spy_commit)

    assert aj.flush(conn, measured=False) == 4
    assert {"run_id": "run-multi", "lane": "live"} in recorded_scopes
    assert {"run_id": "run-multi", "lane": "history"} in recorded_scopes
    assert {"attempt_id": no_run_none} in recorded_scopes
    assert {"attempt_id": no_run_empty} in recorded_scopes
    assert all(scope != {"lane": "live"} for scope in recorded_scopes)
    assert all(scope != {"lane": "history"} for scope in recorded_scopes)

    stored = {
        r["attempt_id"]: r
        for r in pyw.scan_table("ops", attempts.ATTEMPT_TABLE_NAME).to_pylist()
    }
    assert set(stored) == {sibling_id, multi_live, multi_hist, no_run_none, no_run_empty}
    assert stored[sibling_id]["run_id"] == "run-existing"


def test_mark_duplicates_acquires_edition_lock_with_state_dir(tmp_path, monkeypatch):
    import hashlib

    writer = _make_writer(tmp_path, subdir="mark_dup_lock")
    lock_root = tmp_path / "state"
    qual_payload = _match_payload(990001, "11", slug="eng.1_qual", year=2020)
    bronze_writer.write_tournament_batch(
        bronze_writer.TournamentBatch("eng.1_qual", 2020, [qual_payload]),
        trino=writer,
        state_dir=lock_root,
    )

    lock_calls: list[tuple[str, int, object]] = []
    orig_edition_lock = history.edition_lock

    def tracking_lock(slug, year, state_dir=None):
        lock_calls.append((slug, year, state_dir))
        return orig_edition_lock(slug, year, state_dir)

    monkeypatch.setattr(history, "edition_lock", tracking_lock)
    history.mark_duplicates(
        writer, "eng.1:2020", "eng.1_qual", 2020, [990001], state_dir=lock_root
    )

    assert lock_calls == [("eng.1_qual", 2020, lock_root)]
    expected_lock = (
        lock_root
        / "edition-locks"
        / f"{hashlib.sha256(b'eng.1_qual:2020').hexdigest()}.lock"
    )
    assert expected_lock.exists()

    rows = writer.pyiceberg_writer.scan_table(
        "bronze",
        "espn_match",
        row_filter={"competition_slug": "eng.1_qual", "season_year": 2020},
    ).to_pylist()
    assert len(rows) == 1 and rows[0]["duplicate_of"] == "eng.1:2020"

    # Verify reparse_raw passes state_dir through to mark_duplicates.
    corpus_dir = tmp_path / "reparse_qual"
    _, manifest, editions, store, _ = build_reparse_corpus(corpus_dir)
    reparse_lock_root = tmp_path / "reparse_state"
    reparse_calls: list[dict[str, object]] = []
    monkeypatch.setattr(
        reparse_raw,
        "duplicate_owners",
        lambda *_a, **_kw: ({}, {("eng.1_qual", 2020): [990001]}),
    )
    monkeypatch.setattr(
        reparse_raw,
        "mark_duplicates",
        lambda *_a, **kw: reparse_calls.append(dict(kw)),
    )
    report = reparse_raw.run(
        manifest,
        editions,
        store=store,
        trino=writer,
        batch_size=1,
        code_sha="a" * 40,
        state_dir=reparse_lock_root,
    )
    assert report["matches"][0]["outcome"] == "written"
    assert reparse_calls == [{"state_dir": reparse_lock_root}]


def test_live_debt_and_deep_plan_fail_closed_when_match_table_missing(tmp_path):
    from pyiceberg.exceptions import NoSuchTableError

    writer = EspnIcebergWriter(
        catalog_factory=_sql_catalog_factory(tmp_path, subdir="empty_catalog"),
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )
    pyw = writer.pyiceberg_writer

    with pytest.raises(NoSuchTableError):
        history.live_debt(writer, ["eng.1"], NOW)
    with pytest.raises(NoSuchTableError):
        history._load_type_match_state(writer, ["eng.1"], NOW, "eng.1", 2025, [1001])

    with pytest.raises(deep.LaneClosed, match="live debt or unknown live state"):
        deep._load_deep_plan_pyiceberg(pyw, ["eng.1"], NOW, [], [])
    with pytest.raises(deep.LaneClosed, match="live debt or unknown live state"):
        deep._load_deep_plan_pyiceberg(pyw, ["eng.1"], NOW, [("eng.1", 2025)], [])

    denom = Denominator({"eng.1": _denominator_with(**{"eng.1": 2025}).row("eng.1")})
    deep_client = HistoryClient({})
    deep_client.gate = SimpleNamespace(
        lane="history",
        purpose="deep",
        state_path=tmp_path / "gate.json",
        admission_check=None,
        sleep_fn=None,
        snapshot=lambda: {},
    )
    deep_client.before_attempt = None
    deep_client.sleep_fn = None

    deep_report = deep.run_deep(
        client=deep_client,
        trino=writer,
        conn=writer.connection,
        denominator=denom,
        run_id="deep-missing-tbl",
        deadline=NOW + timedelta(minutes=5),
        stop_file=tmp_path / "history.off",
        now_fn=lambda: NOW,
    )
    assert deep_report["reason"] == "live debt or unknown live state"
    assert deep_report["completed"] == 0


def test_espn_pyiceberg_writer_caches_catalog_and_file_io(monkeypatch, tmp_path):
    import pyiceberg.catalog as py_catalog
    import pyiceberg.io.pyarrow as py_pa

    catalog_calls = 0
    file_io_calls = 0

    class FakeTable:
        def __init__(self, name):
            self.name = name
            self.io = None

    class FakeCatalog:
        def load_table(self, identifier):
            return FakeTable(identifier)

    def fake_load_catalog(*args, **kwargs):
        nonlocal catalog_calls
        catalog_calls += 1
        return FakeCatalog()

    def fake_file_io(props):
        nonlocal file_io_calls
        file_io_calls += 1
        return SimpleNamespace(props=dict(props))

    monkeypatch.setenv("S3_ENDPOINT", "http://seaweedfs:8333")
    monkeypatch.setenv("S3_ACCESS_KEY", "test-key")
    monkeypatch.setenv("S3_SECRET_KEY", "test-secret")
    monkeypatch.setattr(py_catalog, "load_catalog", fake_load_catalog)
    monkeypatch.setattr(py_pa, "PyArrowFileIO", fake_file_io)

    writer = EspnIcebergWriter()
    pyw = writer.pyiceberg_writer
    t1 = pyw.load_table("bronze", "espn_match")
    t2 = pyw.load_table("bronze", "espn_match_lineup")
    t3 = pyw.load_table("ops", "espn_history_queue_v1")
    assert catalog_calls == 1
    assert file_io_calls == 1
    assert t1.io is t2.io is t3.io

    writer.close()
    t4 = pyw.load_table("bronze", "espn_match")
    assert catalog_calls == 2
    assert file_io_calls == 2
    assert t4.io is not t1.io

    monkeypatch.undo()
    factory_calls = 0
    factory = _sql_catalog_factory(tmp_path, subdir="cached_factory")

    def counting_factory():
        nonlocal factory_calls
        factory_calls += 1
        return factory()

    sql_writer = EspnIcebergWriter(catalog_factory=counting_factory)
    bronze_schema.ensure_bronze_tables(sql_writer)
    assert factory_calls >= 2


def test_grouped_write_commits_single_snapshot_per_table(tmp_path):
    writer = _make_writer(tmp_path, subdir="single_snap")
    all_4 = (
        "espn_match",
        "espn_match_lineup",
        "espn_team_stats",
        "espn_match_events",
    )
    snaps_0 = _snapshot_counts(writer, "bronze", all_4)

    batches = [
        bronze_writer.TournamentBatch(
            "eng.1",
            2020,
            [_match_payload(101, "a1", slug="eng.1", year=2020, fixture="summary_eng1_2020.json")],
        ),
        bronze_writer.TournamentBatch(
            "ger.2",
            2016,
            [_match_payload(102, "b1", slug="ger.2", year=2016, fixture="summary_ger2_2016.json")],
        ),
        bronze_writer.TournamentBatch(
            "uefa.champions",
            2010,
            [_match_payload(103, "c1", slug="uefa.champions", year=2010, fixture="summary_ucl_2010.json")],
        ),
    ]
    receipts_1 = bronze_writer.write_ready_batches(batches, trino=writer)
    assert len(receipts_1) == 3

    snaps_1 = _snapshot_counts(writer, "bronze", all_4)
    for tbl in all_4:
        assert snaps_1[tbl] - snaps_0[tbl] == 1, f"{tbl} added {snaps_1[tbl] - snaps_0[tbl]} snapshots"

    # Idempotent repeat adds 0 new snapshots across all 4 tables.
    bronze_writer.write_ready_batches(batches, trino=writer)
    assert _snapshot_counts(writer, "bronze", all_4) == snaps_1


def test_history_coalesces_tiny_cup_rounds_and_flushes_on_budget_stop(tmp_path, monkeypatch):
    writer = _make_writer(tmp_path, subdir="coalesce_cup")
    history.ensure_queue_table(writer.connection)
    journal.ensure_journal_table(writer.connection)

    season_doc = json.loads((PROBES / "summary_eng1_2020.json").read_bytes())
    raw_bytes_map: dict[str, bytes] = {}
    denom = _denominator_with(**{"eng.1": 2021})

    def page_doc(ids):
        return json.dumps(
            {
                "count": len(ids),
                "pageIndex": 1,
                "pageSize": 100,
                "pageCount": 1,
                "items": [
                    {"$ref": f"https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/events/{eid}?lang=en"}
                    for eid in ids
                ],
            }
        ).encode("utf-8")

    raw_bytes_map[_req_key(urls.league_seasons("eng.1", 1, limit=100))] = json.dumps(
        {
            "count": 1,
            "pageIndex": 1,
            "pageSize": 100,
            "pageCount": 1,
            "items": [
                {"$ref": "https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2020?lang=en"}
            ],
        }
    ).encode("utf-8")
    raw_bytes_map[_req_key(urls.season("eng.1", 2020))] = json.dumps(
        {
            "year": 2020,
            "displayName": "2020-21 Cup",
            "startDate": "2020-08-01T00:00Z",
            "endDate": "2021-06-01T00:00Z",
            "types": {
                "count": 3,
                "pageIndex": 1,
                "pageSize": 3,
                "pageCount": 1,
                "items": [
                    {
                        "$ref": "https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2020/types/1?lang=en",
                        "id": "1",
                        "name": "Round 1",
                        "slug": "round-1",
                        "startDate": "2020-08-01T00:00Z",
                        "endDate": "2020-12-01T00:00Z",
                    },
                    {
                        "$ref": "https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2020/types/2?lang=en",
                        "id": "2",
                        "name": "Round 2",
                        "slug": "round-2",
                        "startDate": "2020-12-02T00:00Z",
                        "endDate": "2021-03-01T00:00Z",
                    },
                    {
                        "$ref": "https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2020/types/3?lang=en",
                        "id": "3",
                        "name": "Final",
                        "slug": "final",
                        "startDate": "2021-03-02T00:00Z",
                        "endDate": "2021-06-01T00:00Z",
                    },
                ],
            },
        }
    ).encode("utf-8")
    round_eids = {1: [7001], 2: [7002, 7003], 3: [7004, 7005]}
    for stype, eids in round_eids.items():
        raw_bytes_map[_req_key(urls.type_events("eng.1", 2020, stype, 1, limit=100))] = page_doc(eids)
        for eid in eids:
            doc = json.loads(json.dumps(season_doc))
            doc["header"]["id"] = str(eid)
            doc["header"]["competitions"][0]["id"] = str(eid)
            raw_bytes_map[_req_key(urls.summary("eng.1", eid))] = json.dumps(doc).encode("utf-8")

    # 1. Normal multi-type cup run coalesces all 3 small rounds (5 matches) into 1 Bronze batch.
    client = HistoryClient(raw_bytes_map)
    run = history.run_history(
        client=client,
        trino=writer,
        conn=writer.connection,
        denominator=denom,
        scope=[("eng.1", 2020)],
        run_id="cup-1",
        deadline=NOW + timedelta(minutes=10),
        now_fn=lambda: NOW,
    )
    assert run.reason == history.IDLE
    assert run.matches == 5
    assert run.batches == 1
    q = history.load_queue(writer.connection)
    assert all(q[("eng.1", 2020, st)].state == history.DONE for st in (1, 2, 3))

    # 2. Bronze write failure must NOT mark buffered queue rows as DONE.
    writer_fail = _make_writer(tmp_path, subdir="coalesce_fail")
    history.ensure_queue_table(writer_fail.connection)
    journal.ensure_journal_table(writer_fail.connection)
    monkeypatch.setattr(
        history,
        "write_ready_batches",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    with pytest.raises(RuntimeError, match="boom"):
        history.run_history(
            client=HistoryClient(raw_bytes_map),
            trino=writer_fail,
            conn=writer_fail.connection,
            denominator=denom,
            scope=[("eng.1", 2020)],
            run_id="cup-fail",
            deadline=NOW + timedelta(minutes=10),
            now_fn=lambda: NOW,
        )
    q_fail = history.load_queue(writer_fail.connection)
    assert all(
        q_fail.get(("eng.1", 2020, st)) is None
        or q_fail[("eng.1", 2020, st)].state != history.DONE
        for st in (1, 2, 3)
    )

    # 3. Budget stop on a later type flushes previously buffered matches cleanly.
    monkeypatch.undo()
    writer_budget = _make_writer(tmp_path, subdir="coalesce_budget")
    history.ensure_queue_table(writer_budget.connection)
    journal.ensure_journal_table(writer_budget.connection)
    ticks = [NOW]

    def adv_now():
        return ticks[0]

    budget_client = HistoryClient(raw_bytes_map)

    def stop_on_round3(key: str):
        if "types/3/events" in key:
            ticks[0] = NOW + timedelta(minutes=20)

    budget_client.hook = stop_on_round3
    run_budget = history.run_history(
        client=budget_client,
        trino=writer_budget,
        conn=writer_budget.connection,
        denominator=denom,
        scope=[("eng.1", 2020)],
        run_id="cup-budget",
        deadline=NOW + timedelta(minutes=10),
        now_fn=adv_now,
    )
    assert run_budget.reason == history.BUDGET
    assert run_budget.matches == 3
    assert run_budget.batches == 1
    assert writer_budget.pyiceberg_writer.scan_table("bronze", "espn_match").num_rows == 3


def test_deep_plan_pyiceberg_prunes_to_debt_window_and_needed_editions(tmp_path, monkeypatch):
    writer = _make_writer(tmp_path, subdir="deep_prune")
    pyw = writer.pyiceberg_writer
    now = datetime(2026, 9, 25, 12, 0, tzinfo=timezone.utc)

    # Unrelated historical row + needed edition row (eng.1:2020)
    needed_row = bronze_writer.batch_rows(
        [_match_payload(901, "aa", slug="eng.1", year=2020)], stamp=bronze_writer._new_stamp()
    )[bronze_schema.MATCH_TABLE][0]
    needed_row["first_published_at"] = now.replace(tzinfo=None)
    needed_row["played_final"] = True
    needed_row["duplicate_of"] = None

    unrelated_row = bronze_writer.batch_rows(
        [_match_payload(902, "ab", slug="esp.1", year=2018)], stamp=bronze_writer._new_stamp()
    )[bronze_schema.MATCH_TABLE][0]
    unrelated_row["first_published_at"] = now.replace(tzinfo=None)
    unrelated_row["played_final"] = True
    unrelated_row["duplicate_of"] = None

    pyw.commit_batch(
        [needed_row, unrelated_row],
        trino_manager.WriteSpec(
            database=bronze_schema.BRONZE_DATABASE,
            table=bronze_schema.MATCH_TABLE,
            mode="append",
            natural_key=(),
            scope_filter={},
            source="espn",
        ),
    )

    seen_filters: list[object] = []
    orig_scan = deep.scan_pyiceberg_rows

    def spy_scan(*args, **kwargs):
        seen_filters.append(kwargs.get("row_filter_expr"))
        return orig_scan(*args, **kwargs)

    monkeypatch.setattr(deep, "scan_pyiceberg_rows", spy_scan)

    plan = deep._load_deep_plan_pyiceberg(pyw, ["eng.1"], now, [], [("eng.1", 2020)])
    assert list(plan) == [("eng.1", 2020)]
    assert [row[0] for row in plan[("eng.1", 2020)]] == [901]
    assert len(seen_filters) == 1
    filter_repr = repr(seen_filters[0])
    assert "kickoff" in filter_repr and "eng.1" in filter_repr

    # Live-debt match in any season_year still raises LaneClosed even when pruning to needed.
    debt_row = bronze_writer.batch_rows(
        [_match_payload(903, "ac", slug="eng.1", year=2019)], stamp=bronze_writer._new_stamp()
    )[bronze_schema.MATCH_TABLE][0]
    debt_row["kickoff"] = (now - timedelta(hours=24)).replace(tzinfo=None)
    debt_row["first_published_at"] = None
    debt_row["duplicate_of"] = None
    debt_row["disposition"] = "complete"
    debt_row["terminal_nonplayed"] = False
    debt_row["status"] = "STATUS_FULL_TIME"
    pyw.commit_batch(
        [debt_row],
        trino_manager.WriteSpec(
            database=bronze_schema.BRONZE_DATABASE,
            table=bronze_schema.MATCH_TABLE,
            mode="append",
            natural_key=(),
            scope_filter={},
            source="espn",
        ),
    )
    with pytest.raises(deep.LaneClosed):
        deep._load_deep_plan_pyiceberg(pyw, ["eng.1"], now, [], [("eng.1", 2020)])
