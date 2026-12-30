"""Offline unit tests for Transfermarkt P1 smart daily auto-refresh."""

from __future__ import annotations

import gzip
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
from pyarrow import fs as pafs
import pytest
import trino.dbapi
from pyiceberg.catalog.sql import SqlCatalog

from dags.scripts import run_transfermarkt_daily_refresh as cli
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.base.safe_raw import safe_gzip_decompress
from scrapers.transfermarkt.daily_refresh import (
    PlayerUniverseEntry,
    build_targeted_refresh_plan,
    daily_refresh_status,
    derive_edition_id,
    diff_player_signal,
    filter_due_players,
    load_daily_state,
    load_player_universe,
    pack_signal_packets,
    refresh_changed_players,
    scan_player_signals,
)
from scrapers.transfermarkt.client import SourceStreamPaused
from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
from scrapers.transfermarkt.orchestrator import planned_urls
from scrapers.transfermarkt.raw_store import RawResponseStore
from scrapers.transfermarkt.tmapi import MAX_PLAYER_IDS, MAX_PLAYERS_QUERY_BYTES, parse_player_signals
from scrapers.transfermarkt.writer import (
    BRONZE_DB,
    CORE_RECEIPTS_TABLE_NAME,
    OPS_DB,
    ensure_core_tables,
)

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "transfermarkt"
STAGE_A = FIXTURES / "stage_a_rewrite"


@pytest.fixture(autouse=True)
def forbid_trino_and_isolate_lock(monkeypatch, tmp_path):
    """Guarantee Zero-Trino execution across all P1 tests."""
    monkeypatch.setenv("TM_WRITER_LOCK_PATH", str(tmp_path / "tm-writer.lock"))
    monkeypatch.delenv("TM_WRITER_LOCK_SHARED_FILE_ID", raising=False)

    def _forbid_trino(*args, **kwargs):
        raise AssertionError(f"Zero-Trino violation: {args} {kwargs}")

    monkeypatch.setattr(trino.dbapi, "connect", _forbid_trino)


def _make_writer(tmp_path: Path, name: str = "tm_daily") -> PyIcebergBronzeWriter:
    warehouse = tmp_path / name / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / name / "catalog.db"

    def factory():
        return SqlCatalog(
            name,
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )

    return PyIcebergBronzeWriter(catalog_factory=factory)


class _FakeLedger:
    def __init__(self) -> None:
        self.requests = 0
        self.bytes = 0

    def snapshot(self) -> dict[str, int]:
        return {"requests": self.requests, "provider_metered_bytes": self.bytes}


class _StubClient:
    """In-memory HTTP client writing captures directly to RawResponseStore."""

    def __init__(self, raw_store: RawResponseStore, handler) -> None:
        self.raw_store = raw_store
        self.handler = handler
        self.traffic_ledger = _FakeLedger()
        self.calls: list[tuple[str, str]] = []

    def fetch(self, url: str, *, as_json: bool = True, max_attempts: int = 3, label: str = "", context=None):
        _ = (as_json, max_attempts, context)
        self.calls.append((label, url))
        self.traffic_ledger.requests += 1
        result = self.handler(url, label)
        if isinstance(result, BaseException):
            raise result
        status_code = 200
        error = None
        if isinstance(result, tuple):
            status_code, payload, error = result
        else:
            payload = result
        if status_code == 0:
            return SimpleNamespace(
                ok=False,
                value=None,
                raw_capture_id=None,
                status_code=0,
                error=error,
            )
        body = (
            payload
            if isinstance(payload, bytes)
            else json.dumps(payload, separators=(",", ":")).encode("utf-8")
        )
        self.traffic_ledger.bytes += len(body)
        cap = self.raw_store.store_attempt(
            url=url,
            body=body,
            status_code=status_code,
            headers={"content-type": "application/json"},
            fetched_at="2026-12-21T12:00:00+00:00",
            cycle_id="test-cycle",
            scope_id="test-scope",
            endpoint=label,
            attempt=self.traffic_ledger.requests,
        )
        return FetchOutcome(
            status=FetchStatus.OK if status_code == 200 else FetchStatus.RETRY_EXHAUSTED,
            value=payload if isinstance(payload, dict) else None,
            raw_capture_id=cap.capture_id,
            raw_body_hash=cap.content_hash,
            raw_fetched_at=cap.fetched_at,
            status_code=status_code,
            error=error,
        )


def test_derive_edition_id_and_pack_signal_packets_respect_bounds():
    assert derive_edition_id("2627") == "2026"
    assert derive_edition_id("2025") == "2024"
    assert derive_edition_id("2026") == "2025"
    assert derive_edition_id("9900") == "1999"
    assert derive_edition_id("bad") == "2026"

    # 8-digit IDs make `ids[]=12345678` ~17 bytes in query string (> 100 won't fit 2000 bytes if >117,
    # while 10-digit IDs ~21 bytes pack <= 95 IDs per packet before 2000-byte ceiling).
    long_ids = [str(1_000_000_000 + i) for i in range(150)]
    packets = pack_signal_packets([long_ids[0], *long_ids])
    assert len(packets) == 2
    seen: list[str] = []
    for pkt in packets:
        assert 1 <= len(pkt.player_ids) <= MAX_PLAYER_IDS
        query = pkt.url.split("?", 1)[1]
        assert len(query.encode("ascii")) <= MAX_PLAYERS_QUERY_BYTES
        seen.extend(pkt.player_ids)
    assert seen == long_ids


def test_diff_player_signal_detects_exact_change_reasons_from_real_fixture():
    payload = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    expected_ids = [row["id"] for row in payload["data"]]
    signals = parse_player_signals(payload, expected_ids=expected_ids)
    base = signals[expected_ids[0]]

    assert diff_player_signal(None, base, seed_only=True) == ()
    assert diff_player_signal(None, base, seed_only=False) == ("new_player",)

    same_prev = {
        "signature": base.signature,
        "mv_eur": base.market_value_eur or None,
        "mv_date": base.market_value_date,
        "club_ids": list(base.club_ids),
        "contract_until": base.contract_until,
    }
    assert diff_player_signal(same_prev, base) == ()

    changed_mv_club = dict(same_prev, signature="old-sig", mv_eur=999_999, club_ids=["1"])
    assert diff_player_signal(changed_mv_club, base) == (
        "club_changed",
        "market_value_changed",
    )

    changed_attr_only = dict(same_prev, signature="different-attrs-sig")
    assert diff_player_signal(changed_attr_only, base) == ("attributes_changed",)


def test_filter_due_players_rotates_oldest_first_and_skips_fresh():
    universe = [
        PlayerUniverseEntry("10", "GB1", "2627", "2026", "1"),
        PlayerUniverseEntry("20", "GB1", "2627", "2026", "2"),
        PlayerUniverseEntry("30", "GB1", "2627", "2026", "3"),
    ]
    now = datetime(2026, 12, 21, 15, 0, tzinfo=timezone.utc)
    state = {
        "players": {
            "10": {"scanned_at": (now - timedelta(hours=2)).isoformat()},
            "20": {"scanned_at": (now - timedelta(hours=30)).isoformat()},
        }
    }
    due = filter_due_players(universe, state, now=now, min_rescan_hours=20.0)
    assert [e.player_id for e in due] == ["30", "20"]


def test_scan_player_signals_persists_before_stream_pause_and_resumes_cleanly(tmp_path):
    fixture = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    rows_by_id = {row["id"]: row for row in fixture["data"]}
    pids = list(rows_by_id)[:2]
    universe = [
        PlayerUniverseEntry(pids[0], "URU1", "2627", "2026", "84744"),
        PlayerUniverseEntry(pids[1], "GB1", "2627", "2026", "631"),
    ]
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"

    # First sweep stops cleanly on SourceStreamPaused before touching network
    paused_client = _StubClient(raw_store, lambda _u, _l: SourceStreamPaused(1797875060.0))
    s1 = scan_player_signals(
        universe=universe,
        state_path=state_path,
        client=paused_client,
        raw_store=raw_store,
        cycle_id="scan-1",
    )
    assert s1.packets_fetched == 0
    assert "SourceStreamPaused" in (s1.stopped_reason or "")

    # Second sweep seeds without queueing existing players
    def serve_ok(url: str, _label: str):
        from urllib.parse import parse_qs, urlsplit

        ids = parse_qs(urlsplit(url).query)["ids[]"]
        return {"success": True, "message": "OK", "data": [rows_by_id[i] for i in ids]}

    ok_client = _StubClient(raw_store, serve_ok)
    s2 = scan_player_signals(
        universe=universe,
        state_path=state_path,
        client=ok_client,
        raw_store=raw_store,
        cycle_id="scan-2",
        seed_only=True,
        now=datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc),
    )
    assert (s2.players_scanned, s2.players_seeded, s2.players_changed) == (2, 2, 0)
    assert load_daily_state(state_path)["changed_queue"] == {}

    # Next day, player 0 has a market value bump -> detected & queued, player 1 untouched
    mutated = json.loads(json.dumps(rows_by_id))
    mutated[pids[0]]["marketValueDetails"]["current"]["value"] = 123_456
    mutated[pids[0]]["marketValueDetails"]["current"]["determined"] = "2026-12-21"

    def serve_mutated(url: str, _label: str):
        from urllib.parse import parse_qs, urlsplit

        ids = parse_qs(urlsplit(url).query)["ids[]"]
        return {"success": True, "message": "OK", "data": [mutated[i] for i in ids]}

    scan_client = _StubClient(raw_store, serve_mutated)
    s3 = scan_player_signals(
        universe=universe,
        state_path=state_path,
        client=scan_client,
        raw_store=raw_store,
        cycle_id="scan-3",
        now=datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc),
    )
    assert (s3.players_scanned, s3.players_changed, s3.players_unchanged) == (2, 1, 1)
    q = load_daily_state(state_path)["changed_queue"]
    assert list(q) == [pids[0]]
    assert q[pids[0]]["reasons"] == ["market_value_changed"]

    st = daily_refresh_status(
        load_daily_state(state_path),
        universe_count=2,
        now=datetime(2026, 12, 21, 13, 0, tzinfo=timezone.utc),
    )
    assert st["fresh_players"] == 2 and st["changed_queue_players"] == 1


def test_scan_player_signals_marks_omitted_id_without_failing_packet(tmp_path):
    fixture = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    rows_by_id = {row["id"]: row for row in fixture["data"]}
    pids = list(rows_by_id)[:2]
    missing_pid = "999999999"
    universe = [
        PlayerUniverseEntry(pids[0], "URU1", "2627", "2026", "84744"),
        PlayerUniverseEntry(pids[1], "GB1", "2627", "2026", "631"),
        PlayerUniverseEntry(missing_pid, "DE1", "2627", "2026", "27"),
    ]
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"

    def serve_partial(_url: str, _label: str):
        return {"success": True, "message": "OK", "data": [rows_by_id[pids[0]], rows_by_id[pids[1]]]}

    client = _StubClient(raw_store, serve_partial)
    now = datetime(2026, 12, 21, 20, 30, tzinfo=timezone.utc)
    summary = scan_player_signals(
        universe=universe,
        state_path=state_path,
        client=client,
        raw_store=raw_store,
        cycle_id="scan-partial",
        seed_only=True,
        now=now,
    )
    assert summary.packet_errors == 0
    assert summary.packets_fetched == 1
    assert summary.players_scanned == 2
    assert summary.players_seeded == 2
    assert summary.players_missing == 1

    persisted = load_daily_state(state_path)
    assert persisted["changed_queue"] == {}
    tombstone = persisted["players"][missing_pid]
    assert tombstone["missing_in_tmapi"] is True
    assert tombstone["scanned_at"]
    assert filter_due_players(universe, persisted, now=now + timedelta(minutes=5)) == []


def test_scan_player_signals_stops_on_open_circuit_and_consecutive_failures(tmp_path):
    from scrapers.transfermarkt.daily_refresh import pack_signal_packets

    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    # Create 8 packets (701 players with max 100/packet -> 8 packets)
    universe = [
        PlayerUniverseEntry(str(i), "GB1", "2627", "2026", "1")
        for i in range(1, 702)
    ]
    assert len(pack_signal_packets([e.player_id for e in universe])) == 8

    # 1) Stops immediately once in-run circuit opens (no 495-iteration spam)
    state_circuit = tmp_path / "state_circuit.json"

    def serve_circuit(_url: str, _label: str):
        if len(client_circuit.calls) >= 2:
            return (0, b"", "in-run endpoint circuit is open after 5 failures; it admits a probe after 120s")
        return (0, b"", "transport:connection:TransportStatusError")

    client_circuit = _StubClient(raw_store, serve_circuit)
    s_circuit = scan_player_signals(
        universe=universe,
        state_path=state_circuit,
        client=client_circuit,
        raw_store=raw_store,
        cycle_id="scan-circuit",
    )
    assert s_circuit.packets_fetched == 0
    assert s_circuit.packet_errors == 2
    assert len(client_circuit.calls) == 2
    assert str(s_circuit.stopped_reason or "").startswith("circuit_open:")

    # 2) Stops after 5 consecutive transport failures even without explicit circuit string
    state_consec = tmp_path / "state_consec.json"

    def serve_5_errors(_url: str, _label: str):
        return (0, b"", "transport:connection:TransportStatusError")

    client_consec = _StubClient(raw_store, serve_5_errors)
    s_consec = scan_player_signals(
        universe=universe,
        state_path=state_consec,
        client=client_consec,
        raw_store=raw_store,
        cycle_id="scan-consec",
    )
    assert s_consec.packets_fetched == 0
    assert s_consec.packet_errors == 5
    assert len(client_consec.calls) == 5
    assert str(s_consec.stopped_reason or "").startswith("consecutive_packet_errors:5:")


def test_build_targeted_refresh_plan_and_commit_to_pyiceberg(tmp_path):
    # Check minimal endpoints by reason + calendar-year season compatibility + FENCED_MV_PLAYER_IDS safety
    mv_plan = build_targeted_refresh_plan(
        {"player_id": "28003", "league": "MLS1", "season": "2026", "reasons": ["market_value_changed"]},
        cycle_id="c1",
    )
    assert mv_plan.edition_id == "2025"
    assert len(planned_urls(mv_plan)) == 1 and "marketValueDevelopment" in planned_urls(mv_plan)[0]

    club_only_plan = build_targeted_refresh_plan(
        {"player_id": "28003", "league": "MLS1", "season": "2026", "reasons": ["club_changed"]},
        cycle_id="c1",
    )
    assert len(planned_urls(club_only_plan)) == 1 and "transferHistory" in planned_urls(club_only_plan)[0]

    club_and_mv_plan = build_targeted_refresh_plan(
        {
            "player_id": "28003",
            "league": "MLS1",
            "season": "2026",
            "reasons": ["club_changed", "market_value_changed"],
        },
        cycle_id="c1",
    )
    assert len(planned_urls(club_and_mv_plan)) == 2

    new_player_plan = build_targeted_refresh_plan(
        {"player_id": "28003", "league": "MLS1", "season": "2026", "reasons": ["new_player"]},
        cycle_id="c1",
    )
    assert len(planned_urls(new_player_plan)) == 2

    sig_only_plan = build_targeted_refresh_plan(
        {"player_id": "28003", "league": "MLS1", "season": "2627", "edition_id": "2026", "reasons": ["contract_changed"]},
        cycle_id="c1",
    )
    assert planned_urls(sig_only_plan) == ()

    fenced_plan = build_targeted_refresh_plan(
        {"player_id": "192279", "league": "RU1", "season": "2627", "edition_id": "2026", "reasons": ["market_value_changed"]},
        cycle_id="c1",
    )
    assert planned_urls(fenced_plan) == ()

    # End-to-end targeted refresh into real local Iceberg SqlCatalog
    writer = _make_writer(tmp_path)
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"

    mv_meta = json.loads(
        (
            STAGE_A
            / "captures"
            / "market_value_points"
            / "76099cdddae1c43066d1930ee5c23b1abcce1a19a88c4ef083d08499637bd4a0.json"
        ).read_text(encoding="utf-8")
    )
    mv_payload = json.loads(
        safe_gzip_decompress((STAGE_A / "blobs" / f"{mv_meta['content_hash']}.body.gz").read_bytes()).decode("utf-8")
    )

    # Queue player 351816 (mv changed) and player 99999 (signal-only attributes)
    pid_real = "351816"
    state_path.write_text(
        json.dumps(
            {
                "version": 1,
                "players": {},
                "changed_queue": {
                    pid_real: {
                        "player_id": pid_real,
                        "league": "NL1",
                        "season": "2627",
                        "edition_id": "2026",
                        "reasons": ["market_value_changed"],
                    },
                    "99999": {
                        "player_id": "99999",
                        "league": "NL1",
                        "season": "2627",
                        "edition_id": "2026",
                        "reasons": ["attributes_changed"],
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    client = _StubClient(raw_store, lambda _u, _l: mv_payload)
    summary = refresh_changed_players(
        state_path=state_path,
        client=client,
        raw_store=raw_store,
        writer=writer,
        cycle_id="refresh-c1",
        players_per_commit=50,
    )
    assert summary.players_refreshed == 1
    assert summary.players_signal_only == 1
    assert summary.players_failed == 0
    assert summary.rows_written_by_entity["market_value_points"] > 0
    assert summary.receipts_written == 1
    assert len(client.calls) == 1
    assert load_daily_state(state_path)["changed_queue"] == {}

    mv_rows = writer.scan_table(BRONZE_DB, "transfermarkt_market_value_points").to_pylist()
    assert len(mv_rows) == summary.rows_written_by_entity["market_value_points"]
    recs = writer.scan_table(OPS_DB, CORE_RECEIPTS_TABLE_NAME).to_pylist()
    assert len(recs) == 1


def test_load_player_universe_and_cli_plan_status(tmp_path):
    from scrapers.base.pyiceberg_writer import WriteSpec

    writer = _make_writer(tmp_path, "universe")
    ensure_core_tables(writer, ("squad_memberships",))
    writer.commit_batch(
        [
            {
                "league": "GB1",
                "season": "2627",
                "club_id": "11",
                "club_name": "Arsenal",
                "player_id": "100",
                "player_slug": "p",
                "player_name": "P100",
                "observed_at": "2026-12-18T00:00:00.000000+00:00",
                "observation_status": "observed_present",
                "status_reason": "ok",
            },
            {
                "league": "GB1",
                "season": "2526",
                "club_id": "12",
                "club_name": "Other",
                "player_id": "100",
                "player_slug": "p",
                "player_name": "P100",
                "observed_at": "2026-12-18T00:00:00.000000+00:00",
                "observation_status": "observed_present",
                "status_reason": "ok",
            },
            {
                "league": "TR1",
                "season": "2627",
                "club_id": "36",
                "club_name": "Fener",
                "player_id": "200",
                "player_slug": "p2",
                "player_name": "P200",
                "observed_at": "2026-12-18T00:00:00.000000+00:00",
                "observation_status": "observed_present",
                "status_reason": "ok",
            },
        ],
        WriteSpec(
            database=BRONZE_DB,
            table="transfermarkt_squad_memberships",
            mode="append",
            natural_key=("league", "season", "club_id", "player_id"),
            scope_filter={},
            source="transfermarkt",
            batch_id="seed-u",
        ),
    )

    all_entries = load_player_universe(writer)
    assert [(e.player_id, e.season, e.league) for e in all_entries] == [
        ("100", "2627", "GB1"),
        ("200", "2627", "TR1"),
    ]
    assert [e.player_id for e in load_player_universe(writer, leagues=("TR1",))] == ["200"]

    assert cli.main(["plan", "--state-dir", str(tmp_path)], writer=writer) == 0
    assert cli.main(["status", "--state-dir", str(tmp_path), "--skip-iceberg"]) == 0


def test_scan_player_signals_drops_stale_changed_queue_item_when_omitted(tmp_path):
    fixture = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    rows_by_id = {row["id"]: row for row in fixture["data"]}
    kept_pid = next(iter(rows_by_id))
    missing_pid = "1595869"
    universe = [
        PlayerUniverseEntry(kept_pid, "URU1", "2627", "2026", "84744"),
        PlayerUniverseEntry(missing_pid, "FR5F", "2627", "2026", "14171"),
    ]
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    state_path.write_text(
        json.dumps(
            {
                "version": 1,
                "players": {kept_pid: {"signature": "old"}},
                "changed_queue": {
                    missing_pid: {
                        "player_id": missing_pid,
                        "league": "FR5F",
                        "season": "2627",
                        "edition_id": "2026",
                        "reasons": ["club_changed"],
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    client = _StubClient(raw_store, lambda _u, _l: {"success": True, "message": "OK", "data": [rows_by_id[kept_pid]]})
    summary = scan_player_signals(
        universe=universe,
        state_path=state_path,
        client=client,
        raw_store=raw_store,
        cycle_id="scan-drop-stale-queue",
        now=datetime(2026, 12, 26, 7, 0, tzinfo=timezone.utc),
    )

    assert summary.packet_errors == 0
    assert summary.players_missing == 1
    persisted = load_daily_state(state_path)
    assert missing_pid not in persisted["changed_queue"]
    assert persisted["players"][missing_pid]["missing_in_tmapi"] is True


def test_refresh_changed_players_skips_tombstoned_player_without_network(tmp_path):
    writer = _make_writer(tmp_path, "skip_tombstone")
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    state_path.write_text(
        json.dumps(
            {
                "version": 1,
                "players": {
                    "1595869": {
                        "signature": "old",
                        "missing_in_tmapi": True,
                        "scanned_at": "2026-12-26T06:40:00+00:00",
                    }
                },
                "changed_queue": {
                    "1595869": {
                        "player_id": "1595869",
                        "league": "FR5F",
                        "season": "2627",
                        "edition_id": "2026",
                        "reasons": ["club_changed"],
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    client = _StubClient(raw_store, lambda _u, _l: AssertionError("network must not be called"))
    summary = refresh_changed_players(
        state_path=state_path,
        client=client,
        raw_store=raw_store,
        writer=writer,
        cycle_id="refresh-skip-tombstone",
    )

    assert summary.players_missing_skipped == 1
    assert summary.players_failed == 0
    assert summary.players_refreshed == 0
    assert len(client.calls) == 0
    assert load_daily_state(state_path)["changed_queue"] == {}


def test_refresh_changed_players_marks_and_skips_when_all_endpoints_return_404(tmp_path):
    writer = _make_writer(tmp_path, "skip_all_404")
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    state_path.write_text(
        json.dumps(
            {
                "version": 1,
                "players": {},
                "changed_queue": {
                    "1595869": {
                        "player_id": "1595869",
                        "league": "FR5F",
                        "season": "2627",
                        "edition_id": "2026",
                        "reasons": ["new_player"],
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    client = _StubClient(raw_store, lambda _u, _l: (404, {"message": "Not Found"}, "HTTP 404"))
    summary = refresh_changed_players(
        state_path=state_path,
        client=client,
        raw_store=raw_store,
        writer=writer,
        cycle_id="refresh-all-404",
    )

    assert summary.players_missing_skipped == 1
    assert summary.players_failed == 0
    assert len(client.calls) == 2
    persisted = load_daily_state(state_path)
    assert persisted["changed_queue"] == {}
    assert persisted["players"]["1595869"]["missing_in_tmapi"] is True


def test_refresh_changed_players_club_changed_404_single_transfer_request(tmp_path):
    writer = _make_writer(tmp_path, "club_404")
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    state_path.write_text(
        json.dumps(
            {
                "version": 1,
                "players": {},
                "changed_queue": {
                    "1595869": {
                        "player_id": "1595869",
                        "league": "FR5F",
                        "season": "2627",
                        "edition_id": "2026",
                        "reasons": ["club_changed"],
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    client = _StubClient(raw_store, lambda _u, _l: (404, {"message": "Not Found"}, "HTTP 404"))
    summary = refresh_changed_players(
        state_path=state_path,
        client=client,
        raw_store=raw_store,
        writer=writer,
        cycle_id="refresh-club-404",
    )

    assert summary.players_missing_skipped == 1
    assert summary.players_failed == 0
    assert len(client.calls) == 1
    persisted = load_daily_state(state_path)
    assert persisted["changed_queue"] == {}
    assert persisted["players"]["1595869"]["missing_reason"] == "career_endpoints_404"


def test_refresh_changed_players_still_fails_closed_on_partial_404_and_500(tmp_path):
    writer = _make_writer(tmp_path, "partial_404")
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    state_path.write_text(
        json.dumps(
            {
                "version": 1,
                "players": {},
                "changed_queue": {
                    "1595869": {
                        "player_id": "1595869",
                        "league": "FR5F",
                        "season": "2627",
                        "edition_id": "2026",
                        "reasons": ["new_player"],
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    def serve_mixed(_url: str, label: str):
        if label == "market_value_points":
            return (404, {"message": "Not Found"}, "HTTP 404")
        return (500, {"message": "Upstream Error"}, "HTTP 500")

    client = _StubClient(raw_store, serve_mixed)
    summary = refresh_changed_players(
        state_path=state_path,
        client=client,
        raw_store=raw_store,
        writer=writer,
        cycle_id="refresh-partial-404",
    )

    assert summary.players_missing_skipped == 0
    assert summary.players_failed == 1
    persisted = load_daily_state(state_path)
    assert "1595869" in persisted["changed_queue"]
    assert "1595869" not in persisted["players"]


def _serve_rows(rows_by_id):
    def serve(url: str, _label: str):
        from urllib.parse import parse_qs, urlsplit

        ids = parse_qs(urlsplit(url).query)["ids[]"]
        return {
            "success": True,
            "message": "OK",
            "data": [rows_by_id[i] for i in ids if i in rows_by_id],
        }

    return serve


def test_scan_requeues_player_returning_after_tmapi_omission(tmp_path):
    """TM-5: a queued change dropped by the omission tombstone is not lost."""
    fixture = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    rows_by_id = {row["id"]: row for row in fixture["data"]}
    pid, other_pid = list(rows_by_id)[:2]
    universe = [
        PlayerUniverseEntry(pid, "URU1", "2627", "2026", "84744"),
        PlayerUniverseEntry(other_pid, "GB1", "2627", "2026", "631"),
    ]
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"

    def scan(rows, day: int):
        return scan_player_signals(
            universe=universe,
            state_path=state_path,
            client=_StubClient(raw_store, _serve_rows(rows)),
            raw_store=raw_store,
            cycle_id=f"scan-day-{day}",
            now=datetime(2026, 12, day, 7, 0, tzinfo=timezone.utc),
        )

    scan(rows_by_id, 20)  # first sighting -> queued as new player
    state = load_daily_state(state_path)
    state["changed_queue"] = {}
    state_path.write_text(json.dumps(state), encoding="utf-8")

    mutated = json.loads(json.dumps(rows_by_id))
    mutated[pid]["marketValueDetails"]["current"]["value"] = 123_456
    mutated[pid]["marketValueDetails"]["current"]["determined"] = "2026-12-21"
    scan(mutated, 21)
    assert load_daily_state(state_path)["changed_queue"][pid]["reasons"] == [
        "market_value_changed"
    ]

    # tmapi briefly omits the player before the refresh ran.
    omitted = scan({other_pid: mutated[other_pid]}, 22)
    assert omitted.players_missing == 1
    assert pid not in load_daily_state(state_path)["changed_queue"]

    returned = scan(mutated, 23)  # same signature as on day 21
    assert returned.players_changed == 1
    persisted = load_daily_state(state_path)
    assert persisted["changed_queue"][pid]["reasons"] == ["new_player"]
    assert "missing_in_tmapi" not in persisted["players"][pid]
    plan = build_targeted_refresh_plan(persisted["changed_queue"][pid], cycle_id="c")
    assert plan.market_value_player_ids == (pid,)


def test_scan_does_not_requeue_unchanged_player_after_career_404_tombstone(tmp_path):
    fixture = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    rows_by_id = {row["id"]: row for row in fixture["data"]}
    pid = next(iter(rows_by_id))
    universe = [PlayerUniverseEntry(pid, "URU1", "2627", "2026", "84744")]
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    signal = parse_player_signals(
        {"success": True, "message": "OK", "data": [rows_by_id[pid]]}, expected_ids=(pid,)
    )[pid]
    record = {
        "signature": signal.signature,
        "scanned_at": "2026-12-20T07:00:00+00:00",
        "missing_in_tmapi": True,
        "missing_reason": "career_endpoints_404",
    }
    state_path.write_text(
        json.dumps({"version": 1, "players": {pid: record}, "changed_queue": {}}),
        encoding="utf-8",
    )

    summary = scan_player_signals(
        universe=universe,
        state_path=state_path,
        client=_StubClient(raw_store, _serve_rows(rows_by_id)),
        raw_store=raw_store,
        cycle_id="scan-after-404",
        now=datetime(2026, 12, 23, 7, 0, tzinfo=timezone.utc),
    )

    assert (summary.players_changed, summary.players_unchanged) == (0, 1)
    assert load_daily_state(state_path)["changed_queue"] == {}


def test_scan_keeps_first_detected_at_when_change_is_detected_again(tmp_path):
    fixture = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    rows_by_id = {row["id"]: row for row in fixture["data"]}
    pid = next(iter(rows_by_id))
    universe = [PlayerUniverseEntry(pid, "URU1", "2627", "2026", "84744")]
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    state_path.write_text(
        json.dumps(
            {
                "version": 1,
                "players": {pid: {"signature": "old"}},
                "changed_queue": {
                    pid: {
                        "player_id": pid,
                        "reasons": ["contract_changed"],
                        "detected_at": "2026-12-20T07:00:00+00:00",
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    scan_player_signals(
        universe=universe,
        state_path=state_path,
        client=_StubClient(raw_store, _serve_rows(rows_by_id)),
        raw_store=raw_store,
        cycle_id="scan-redetect",
        now=datetime(2026, 12, 23, 7, 0, tzinfo=timezone.utc),
    )

    entry = load_daily_state(state_path)["changed_queue"][pid]
    assert entry["first_detected_at"] == "2026-12-20T07:00:00+00:00"
    assert entry["detected_at"].startswith("2026-12-23T07:00:00")


def _signal_only_queue(detected_by_pid: dict[str, str]) -> dict[str, Any]:
    return {
        pid: {
            "player_id": pid,
            "league": "GB1",
            "season": "2627",
            "edition_id": "2026",
            "reasons": ["contract_changed"],
            "detected_at": detected_at,
        }
        for pid, detected_at in detected_by_pid.items()
    }


def test_refresh_changed_players_processes_oldest_detected_change_first(tmp_path):
    """TM-3: a capped run drains the oldest queued changes, not the lowest IDs."""
    writer = _make_writer(tmp_path, "queue_order")
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    queue = _signal_only_queue(
        {
            "100": "2026-12-27T07:00:00+00:00",
            "900000": "2026-12-20T07:00:00+00:00",
            "500": "2026-12-25T07:00:00+00:00",
        }
    )
    queue["100"]["first_detected_at"] = "2026-12-19T07:00:00+00:00"
    state_path.write_text(
        json.dumps({"version": 1, "players": {}, "changed_queue": queue}), encoding="utf-8"
    )

    summary = refresh_changed_players(
        state_path=state_path,
        client=_StubClient(raw_store, lambda _u, _l: AssertionError("no network")),
        raw_store=raw_store,
        writer=writer,
        cycle_id="refresh-order",
        limit_players=2,
    )

    assert summary.players_signal_only == 2
    assert list(load_daily_state(state_path)["changed_queue"]) == ["500"]


def test_refresh_changed_players_batches_state_saves_for_skipped_players(tmp_path, monkeypatch):
    """TM-4: skipped players no longer rewrite the full state file one by one."""
    from scrapers.transfermarkt import daily_refresh

    writer = _make_writer(tmp_path, "batched_saves")
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    state_path = tmp_path / "state.json"
    queue = _signal_only_queue(
        {str(1000 + i): f"2026-12-20T07:{i // 60:02d}:{i % 60:02d}+00:00" for i in range(120)}
    )
    state_path.write_text(
        json.dumps({"version": 1, "players": {}, "changed_queue": queue}), encoding="utf-8"
    )
    writes: list[int] = []
    real_save = daily_refresh.save_daily_state

    def counting_save(path, state):
        writes.append(len(state["changed_queue"]))
        real_save(path, state)

    monkeypatch.setattr(daily_refresh, "save_daily_state", counting_save)

    summary = refresh_changed_players(
        state_path=state_path,
        client=_StubClient(raw_store, lambda _u, _l: AssertionError("no network")),
        raw_store=raw_store,
        writer=writer,
        cycle_id="refresh-batched",
        checkpoint_every_skips=50,
    )

    assert summary.players_signal_only == 120
    assert writes == [70, 20, 0]
    persisted = load_daily_state(state_path)
    assert persisted["changed_queue"] == {}
    assert persisted["last_refresh_at"] is not None


def test_scan_summary_reports_real_client_traffic(tmp_path):
    """TM-6: summaries read the production client's ledger, not a zero default."""
    from scrapers.transfermarkt.client import TransfermarktHttpClient
    from scrapers.transfermarkt.models import SharedTrafficLedger
    from tests.unit.scrapers.test_transfermarkt_traffic import _ClientFactory, _FakeResp

    fixture = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    rows = fixture["data"][:2]
    payload = {"success": True, "message": "OK", "data": rows}
    body = json.dumps(payload).encode("utf-8")
    universe = [
        PlayerUniverseEntry(str(row["id"]), "GB1", "2627", "2026", "631") for row in rows
    ]
    store = RawResponseStore.from_uri((tmp_path / "raw").as_uri())
    client = TransfermarktHttpClient(
        proxy="http://127.0.0.1:8080",
        client_factory=_ClientFactory([_FakeResp(body, json_value=payload)]),
        traffic_ledger=SharedTrafficLedger(),
        raw_store=store,
        require_raw_store=True,
    )

    summary = scan_player_signals(
        universe=universe,
        state_path=tmp_path / "state.json",
        client=client,
        raw_store=store,
        cycle_id="scan-real-ledger",
        now=datetime(2026, 12, 23, 7, 0, tzinfo=timezone.utc),
    )

    assert summary.packets_fetched == 1
    assert summary.players_scanned == 2
    assert summary.requests == 1


def test_season_sort_key_orders_split_and_calendar_seasons_chronologically():
    """TM-12: ``2526`` must not outrank a current calendar-year ``2026`` season."""
    from scrapers.transfermarkt.daily_refresh import season_sort_key

    seasons = ["2026", "2627", "2526", "2027", "", "abcd"]
    assert sorted(seasons, key=season_sort_key) == ["", "abcd", "2526", "2026", "2627", "2027"]


def test_load_player_universe_prefers_current_calendar_season_over_older_split(tmp_path):
    from scrapers.base.pyiceberg_writer import WriteSpec

    writer = _make_writer(tmp_path, "universe_season_rank")
    ensure_core_tables(writer, ("squad_memberships",))

    def row(league: str, season: str, club_id: str, player_id: str) -> dict[str, str]:
        return {
            "league": league,
            "season": season,
            "club_id": club_id,
            "club_name": f"C{club_id}",
            "player_id": player_id,
            "player_slug": "p",
            "player_name": f"P{player_id}",
            "observed_at": "2026-12-18T00:00:00.000000+00:00",
            "observation_status": "observed_present",
            "status_reason": "ok",
        }

    writer.commit_batch(
        [
            row("BRA1", "2026", "210", "300"),
            row("PO1", "2526", "720", "300"),
            row("BRA1", "2026", "210", "400"),
            row("GB1", "2627", "11", "400"),
        ],
        WriteSpec(
            database=BRONZE_DB,
            table="transfermarkt_squad_memberships",
            mode="append",
            natural_key=("league", "season", "club_id", "player_id"),
            scope_filter={},
            source="transfermarkt",
            batch_id="seed-season-rank",
        ),
    )

    entries = {e.player_id: e for e in load_player_universe(writer)}
    assert (entries["300"].league, entries["300"].season, entries["300"].club_id) == (
        "BRA1",
        "2026",
        "210",
    )
    assert (entries["400"].league, entries["400"].season) == ("GB1", "2627")


def test_sqlite_migration_preserves_full_parity_and_guards_unmigrated_start(tmp_path):
    from scrapers.transfermarkt.daily_refresh import (
        DailyRefreshSqliteStore,
        LEGACY_JSON_STATE_FILE,
        daily_refresh_status_from_path,
        migrate_daily_state_json_to_sqlite,
    )

    json_path = tmp_path / LEGACY_JSON_STATE_FILE
    sqlite_path = tmp_path / "player-signals-state.sqlite3"
    legacy_payload = {
        "version": 1,
        "last_scan_at": "2026-12-30T07:00:00+00:00",
        "last_refresh_at": "2026-12-30T08:00:00+00:00",
        "players": {
            "101": {
                "signature": "sig-101",
                "mv_eur": 500000,
                "mv_date": "2026-11-01",
                "club_ids": ["11", "12"],
                "contract_until": "2028-06-30",
                "scanned_at": "2026-12-30T06:00:00+00:00",
                "raw_capture_id": "cap-101",
            },
            "202": {
                "signature": None,
                "scanned_at": "2026-12-30T06:05:00+00:00",
                "raw_capture_id": "cap-202",
                "missing_in_tmapi": True,
                "missing_reason": "tmapi_omitted",
            },
        },
        "changed_queue": {
            "101": {
                "player_id": "101",
                "league": "GB1",
                "season": "2627",
                "edition_id": "2026",
                "club_id": "11",
                "reasons": ["market_value_changed", "club_changed"],
                "detected_at": "2026-12-30T06:00:00+00:00",
                "first_detected_at": "2026-12-29T06:00:00+00:00",
                "signal_capture_id": "cap-101",
            }
        },
    }
    json_path.write_text(json.dumps(legacy_payload), encoding="utf-8")

    # Fail-closed guard refuses starting on missing SQLite while legacy JSON exists
    with pytest.raises(RuntimeError, match="Unmigrated legacy state"):
        load_daily_state(sqlite_path)

    report = migrate_daily_state_json_to_sqlite(json_path, sqlite_path)
    assert report["players_count"] == 2
    assert report["changed_queue_count"] == 1
    assert sqlite_path.exists()

    exported = load_daily_state(sqlite_path)
    assert set(exported["players"]) == {"101", "202"}
    assert exported["players"]["101"]["mv_eur"] == 500000
    assert exported["players"]["101"]["club_ids"] == ["11", "12"]
    assert exported["players"]["202"]["missing_in_tmapi"] is True
    assert exported["players"]["202"]["missing_reason"] == "tmapi_omitted"
    assert exported["changed_queue"]["101"]["reasons"] == [
        "club_changed",
        "market_value_changed",
    ]
    assert exported["changed_queue"]["101"]["first_detected_at"] == "2026-12-29T06:00:00+00:00"
    assert exported["last_scan_at"] == "2026-12-30T07:00:00+00:00"

    status = daily_refresh_status_from_path(
        sqlite_path,
        universe_count=3,
        now=datetime(2026, 12, 30, 9, 0, tzinfo=timezone.utc),
    )
    assert status["tracked_players"] == 2
    assert status["fresh_players"] == 2
    assert status["never_scanned_players"] == 1
    assert status["changed_queue_players"] == 1

    with DailyRefreshSqliteStore(sqlite_path) as store:
        assert store.get_meta("migrated_from_json_sha256") == report["json_sha256"]


def test_sqlite_wal_concurrent_scan_and_refresh_preserves_overlapping_reason(tmp_path):
    """Concurrent scan adding a new reason while refresh finishes old reason loses nothing."""
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from scrapers.transfermarkt.daily_refresh import (
        DailyRefreshSqliteStore,
        mark_scan_finished,
        mark_scan_started,
    )

    fixture = json.loads((FIXTURES / "tmapi_signal_packet_real.json").read_text(encoding="utf-8"))
    rows_by_id = {row["id"]: row for row in fixture["data"]}
    pid = list(rows_by_id)[0]
    sqlite_path = tmp_path / "player-signals-state.sqlite3"
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    writer = _make_writer(tmp_path, "concurrent_wal")

    # Seed player with club_changed in queue at revision 1 (mv untouched)
    orig_row = json.loads(json.dumps(rows_by_id[pid]))
    changed_row = json.loads(json.dumps(rows_by_id[pid]))
    changed_row["attributes"]["marketValue"] = 9_999_999
    with DailyRefreshSqliteStore(sqlite_path) as store:
        store.replace_from_state_dict(
            {
                "version": 2,
                "players": {
                    pid: {
                        "signature": "old-sig",
                        "mv_eur": orig_row["attributes"].get("marketValue"),
                        "mv_date": None,
                        "club_ids": ["999"],
                        "contract_until": None,
                        "scanned_at": "2026-12-20T00:00:00+00:00",
                        "raw_capture_id": "seed-cap",
                    }
                },
                "changed_queue": {
                    pid: {
                        "player_id": pid,
                        "league": "GB1",
                        "season": "2627",
                        "edition_id": "2026",
                        "club_id": "999",
                        "reasons": ["attributes_changed"],
                        "detected_at": "2026-12-20T00:00:00+00:00",
                        "first_detected_at": "2026-12-20T00:00:00+00:00",
                        "signal_capture_id": "seed-cap",
                    }
                },
                "last_scan_at": None,
                "last_refresh_at": None,
            }
        )

    refresh_started = threading.Event()
    scan_updated = threading.Event()
    run_id = "manual__concurrent"
    mark_scan_started(sqlite_path, run_id)

    def _run_scan():
        refresh_started.wait(timeout=10)
        client = _StubClient(
            raw_store,
            lambda _u, _l: {"success": True, "message": "OK", "data": [changed_row]},
        )
        try:
            return scan_player_signals(
                universe=[PlayerUniverseEntry(pid, "GB1", "2627", "2026", "999")],
                state_path=sqlite_path,
                client=client,
                raw_store=raw_store,
                cycle_id=run_id,
                now=datetime(2026, 12, 30, 8, 0, tzinfo=timezone.utc),
            )
        finally:
            scan_updated.set()
            mark_scan_finished(sqlite_path, run_id)

    # Refresh pops signal-only attributes_changed item after scan adds market_value_changed!
    def _run_refresh():
        # Wait right inside fetch-phase simulation by using a 2nd queued item or monkeypatch?
        # Here we call complete_queue_items directly via monkeypatch? No — exercise full refresh_changed_players
        # with real SQLite WAL concurrency by running refresh right as scan executes.
        client = _StubClient(raw_store, lambda _u, _l: {"success": True, "data": []})
        return refresh_changed_players(
            state_path=sqlite_path,
            client=client,
            raw_store=raw_store,
            writer=writer,
            cycle_id=run_id,
            players_per_commit=1,
            await_scan_run_id=run_id,
            poll_interval_seconds=0.05,
        )

    # Test deterministic overlapping revision bump directly on the WAL store first
    with DailyRefreshSqliteStore(sqlite_path) as store:
        claimed = store.fetch_due_queue()[0]
        assert claimed["revision"] == 1
        refresh_started.set()
        scan_summary = _run_scan()
        assert scan_summary.players_changed == 1
        # Complete old revision 1 handling only 'attributes_changed'
        store.complete_queue_items(
            [(pid, claimed["revision"], tuple(claimed["reasons"]), claimed["signal_capture_id"])],
            refreshed_at="2026-12-30T08:01:00+00:00",
        )
        remaining = store.fetch_due_queue()
        assert len(remaining) == 1
        assert "market_value_changed" in remaining[0]["reasons"]
        assert "attributes_changed" not in remaining[0]["reasons"]

    # Now test concurrent multi-threaded scan + refresh draining on WAL without lock errors
    mark_scan_started(sqlite_path, "run-2")
    with DailyRefreshSqliteStore(sqlite_path) as store:
        store.upsert_player_row(
            "777",
            {
                "signature": "sig-777",
                "mv_eur": 100,
                "mv_date": "2026-01-01",
                "club_ids": ["1"],
                "contract_until": None,
                "scanned_at": "2026-12-20T00:00:00+00:00",
                "raw_capture_id": "cap-777",
            },
        )
    refresh_client = _StubClient(raw_store, lambda _u, _l: {"success": True, "data": []})
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_scan = pool.submit(
            lambda: (
                scan_player_signals(
                    universe=[PlayerUniverseEntry(pid, "GB1", "2627", "2026", "999")],
                    state_path=sqlite_path,
                    client=_StubClient(
                        raw_store,
                        lambda _u, _l: {"success": True, "message": "OK", "data": [changed_row]},
                    ),
                    raw_store=raw_store,
                    cycle_id="run-2",
                    min_rescan_hours=0.0,
                ),
                mark_scan_finished(sqlite_path, "run-2"),
            )
        )
        f_refresh = pool.submit(
            refresh_changed_players,
            state_path=sqlite_path,
            client=refresh_client,
            raw_store=raw_store,
            writer=writer,
            cycle_id="run-2",
            await_scan_run_id="run-2",
            poll_interval_seconds=0.05,
        )
        f_scan.result(timeout=10)
        f_refresh.result(timeout=10)
