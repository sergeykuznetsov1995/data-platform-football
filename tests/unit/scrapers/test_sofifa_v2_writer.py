"""Real SqlCatalog + golden-fixture tests for SoFIFA v2 zero-Trino PyIceberg writer."""

from __future__ import annotations

import gzip
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from scrapers.base.pyiceberg_writer import (
    CompletenessGuardError,
    PyIcebergBronzeWriter,
)
from scrapers.base.raw_pipeline import PlanItem, TableBatch
from scrapers.sofifa_v2 import (
    ALL_TABLE_NAMES,
    BRONZE_DATABASE,
    LEAGUE_TABLE,
    LineageContext,
    PLAYER_CHANGELOG_TABLE,
    PLAYER_ROLE_TABLE,
    PLAYER_TABLE,
    ROSTER_TABLE,
    SQUAD_TABLE,
    SoFIFACheckpointStore,
    SoFIFARawStore,
    SoFIFATransport,
    SoFIFATransportBlockedError,
    TABLE_CONTRACTS,
    TEAM_TABLE,
    build_write_spec,
    commit_sofifa_batches,
    ensure_sofifa_tables,
    parse_player_changelog_html,
    run_sofifa_collect,
    run_sofifa_replay,
    verify_bronze_replay_parity,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "sofifa_v2"


def _sql_writer(tmp_path: Path, name: str = "catalog") -> PyIcebergBronzeWriter:
    warehouse = tmp_path / f"{name}_warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / f"{name}.db"

    def factory():
        return SqlCatalog(
            f"sofifa_v2_{name}",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    return PyIcebergBronzeWriter(catalog_factory=factory)


def _lineage() -> LineageContext:
    return LineageContext(
        batch_id="w2-test",
        fetched_at=datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc),
        raw_uri="file:///fixture",
        raw_sha256="a" * 64,
    )


def _fixture_http_get(calls: list[str] | None = None):
    home_bytes = gzip.open(FIXTURES / "fc27_home_270012.html.gz", "rb").read()
    leagues_bytes = (FIXTURES / "leagues_api_270012.json").read_bytes()
    players_bytes = (FIXTURES / "players_showcol_270012.html").read_bytes()
    changelog_bytes = (FIXTURES / "player_changelog_270012.html").read_bytes()
    teams_list_bytes = (FIXTURES / "teams_list_13_270012.html").read_bytes()
    team_card_bytes = (FIXTURES / "team_card_9_270012.html").read_bytes()
    player_card_bytes = (FIXTURES / "player_card_outfield_270012.html").read_bytes()
    empty_changelog_bytes = (
        b'<html><head><title>Test Player FC27 | SoFIFA</title>'
        b'<link rel="canonical" href="https://sofifa.com/player/299001/test-player/270012/">'
        b'</head><body><div class="profile"><h1>Test Player</h1></div></body></html>'
    )

    def http_get(url: str, _timeout: float):
        if calls is not None:
            calls.append(url)
        parts = urlsplit(url)
        path = parts.path
        if path == "/":
            return 200, home_bytes, {"Content-Type": "text/html"}
        if path == "/api/league":
            return 200, leagues_bytes, {"Content-Type": "application/json"}
        if path == "/players":
            return 200, players_bytes, {"Content-Type": "text/html"}
        if path == "/teams":
            return 200, teams_list_bytes, {"Content-Type": "text/html"}
        if path.endswith("/changeLog"):
            if "/player/252371/" in path:
                return 200, changelog_bytes, {"Content-Type": "text/html"}
            return 200, empty_changelog_bytes, {"Content-Type": "text/html"}
        if path.startswith("/team/"):
            return 200, team_card_bytes, {"Content-Type": "text/html"}
        if path.startswith("/player/"):
            return 200, player_card_bytes, {"Content-Type": "text/html"}
        return 404, b"not found", {}

    return http_get


def _minimal_player_row(roster_id: str, player_id: int, name: str = "Player") -> dict:
    row = {field.name: None for field in TABLE_CONTRACTS[PLAYER_TABLE].schema}
    row.update(
        {
            "roster_id": roster_id,
            "player_id": player_id,
            "full_name": f"{name} {player_id}",
            "overall_rating": 75,
            "potential": 80,
            "_source": "sofifa",
            "_ingested_at": datetime(2026, 12, 26, 12, 0),
            "_batch_id": "seed",
            "_source_fetched_at": datetime(2026, 12, 26, 12, 0),
            "raw_uri": "file:///seed",
            "raw_sha256": "b" * 64,
            "parser_version": "sofifa-v2.2.0",
        }
    )
    return row


@pytest.mark.unit
def test_ensure_tables_and_leading_zero_roster_partition_roundtrip(tmp_path: Path):
    writer = _sql_writer(tmp_path, "zeros")
    ensure_sofifa_tables(writer)

    row = _minimal_player_row("070002", 42, "Legacy Star")
    spec = build_write_spec(PLAYER_TABLE, roster_id="070002", batch_id="b-zero")
    res = writer.commit_batch([row], spec)
    assert res.rows_written == 1
    assert res.skipped_idempotent is False

    scanned = writer.scan_table(BRONZE_DATABASE, PLAYER_TABLE, row_filter={"roster_id": "070002"}).to_pylist()
    assert len(scanned) == 1
    assert scanned[0]["roster_id"] == "070002"
    assert scanned[0]["player_id"] == 42

    for table_name in ALL_TABLE_NAMES:
        loaded = writer.load_table(BRONZE_DATABASE, table_name)
        assert loaded.spec().fields[0].name == "roster_id"


@pytest.mark.unit
def test_full_7_table_collect_readback_replay_100_percent_parity_and_idempotency(tmp_path: Path):
    raw_store = SoFIFARawStore(tmp_path / "raw")
    writer_live = _sql_writer(tmp_path, "live")
    calls: list[str] = []

    receipt = run_sofifa_collect(
        raw_store=raw_store,
        writer=writer_live,
        checkpoint_root=tmp_path / "cp",
        run_id="run-full-1",
        http_get=_fixture_http_get(calls),
        cadence="full",
        roster_mode="current",
        league_ids=[13],
        include_changelogs=True,
        include_player_cards=True,
        min_interval_s=0.0,
        jitter_s=0.0,
        page_step=10,
        flush_every=2,
        verify_parity=True,
    )
    assert receipt.status == "success", receipt.errors
    assert receipt.failed == 0
    assert receipt.replay_parity_verified is True
    assert receipt.empty_changelogs >= 1

    expected_fqns = {f"iceberg.{BRONZE_DATABASE}.{name}" for name in ALL_TABLE_NAMES}
    assert set(receipt.replay_parity.keys()) == expected_fqns
    for fqn, stats in receipt.replay_parity.items():
        assert stats["count"] > 0, fqn
        assert stats["count"] == stats["natural_keys"], fqn

    # Re-replay into the same catalog -> 0 new Iceberg snapshots across all 7 tables.
    snaps_before = {
        name: len(list(writer_live.load_table(BRONZE_DATABASE, name).snapshots()))
        for name in ALL_TABLE_NAMES
    }
    idempotent_receipt = run_sofifa_replay(
        raw_store=raw_store,
        writer=writer_live,
        run_id="run-replay-idem",
        verify_parity=True,
    )
    assert idempotent_receipt.status == "success", idempotent_receipt.errors
    assert idempotent_receipt.committed_snapshots == 0
    assert idempotent_receipt.replay_parity_verified is True
    snaps_after = {
        name: len(list(writer_live.load_table(BRONZE_DATABASE, name).snapshots()))
        for name in ALL_TABLE_NAMES
    }
    assert snaps_after == snaps_before

    # Zero-network replay into a brand-new catalog must match live Bronze 100%.
    writer_replay = _sql_writer(tmp_path, "replay_clean")
    clean_replay = run_sofifa_replay(
        raw_store=raw_store,
        writer=writer_replay,
        run_id="run-replay-clean",
        verify_parity=True,
    )
    assert clean_replay.status == "success", clean_replay.errors
    assert clean_replay.fetched == 0
    assert clean_replay.replay_parity_verified is True
    assert clean_replay.replay_parity == receipt.replay_parity

    for name in ALL_TABLE_NAMES:
        live_rows = writer_live.scan_table(BRONZE_DATABASE, name).num_rows
        replay_rows = writer_replay.scan_table(BRONZE_DATABASE, name).num_rows
        assert replay_rows == live_rows, name


@pytest.mark.unit
def test_completeness_guard_protects_existing_roster_partition_and_isolates_spillover(tmp_path: Path):
    writer = _sql_writer(tmp_path, "guard")
    ensure_sofifa_tables(writer)

    seed_27 = [_minimal_player_row("270012", pid, "Curr") for pid in range(1, 11)]
    seed_24 = [_minimal_player_row("240050", pid, "Hist") for pid in range(101, 111)]
    commit_sofifa_batches(
        [
            TableBatch(build_write_spec(PLAYER_TABLE, roster_id="270012"), tuple(seed_27)),
            TableBatch(build_write_spec(PLAYER_TABLE, roster_id="240050"), tuple(seed_24)),
        ],
        writer,
        batch_id="seed-batch",
    )

    # Truncated replacement (2 < 90% of 10) must fail closed and leave 270012 intact.
    truncated = [_minimal_player_row("270012", 1, "Curr"), _minimal_player_row("270012", 2, "Curr")]
    with pytest.raises(CompletenessGuardError):
        commit_sofifa_batches(
            [TableBatch(build_write_spec(PLAYER_TABLE, roster_id="270012"), tuple(truncated))],
            writer,
            batch_id="trunc-batch",
            target_roster_id="270012",
            replace_target_roster_tables={PLAYER_TABLE},
            min_replace_ratio=0.9,
        )
    assert writer.scan_table(BRONZE_DATABASE, PLAYER_TABLE, row_filter={"roster_id": "270012"}).num_rows == 10

    # Full 270012 batch + 1 historical spill-over row replaces 270012 and upserts 240050 safely.
    mixed = [
        *[_minimal_player_row("270012", pid, "Refreshed") for pid in range(1, 11)],
        _minimal_player_row("240050", 999, "Spillover"),
    ]
    commit_sofifa_batches(
        [TableBatch(build_write_spec(PLAYER_TABLE, roster_id="270012"), tuple(mixed))],
        writer,
        batch_id="mixed-batch",
        target_roster_id="270012",
        replace_target_roster_tables={PLAYER_TABLE},
        min_replace_ratio=0.9,
    )
    assert writer.scan_table(BRONZE_DATABASE, PLAYER_TABLE, row_filter={"roster_id": "270012"}).num_rows == 10
    assert writer.scan_table(BRONZE_DATABASE, PLAYER_TABLE, row_filter={"roster_id": "240050"}).num_rows == 11

    # Partial single-league run (upsert_only_tables) preserves sibling players in 270012.
    partial_one = [_minimal_player_row("270012", 500, "NewLeague")]
    commit_sofifa_batches(
        [TableBatch(build_write_spec(PLAYER_TABLE, roster_id="270012"), tuple(partial_one))],
        writer,
        batch_id="partial-batch",
        target_roster_id="270012",
        upsert_only_tables={PLAYER_TABLE},
    )
    assert writer.scan_table(BRONZE_DATABASE, PLAYER_TABLE, row_filter={"roster_id": "270012"}).num_rows == 11


@pytest.mark.unit
def test_empty_changelog_page_returns_empty_while_garbage_fails_closed():
    valid_empty = (
        b'<html><head><title>Some Player FC27 | SoFIFA</title>'
        b'<link rel="canonical" href="https://sofifa.com/player/777/some-player/270012/">'
        b'</head><body><div class="profile"><h1>Some Player</h1></div></body></html>'
    )
    assert (
        parse_player_changelog_html(
            valid_empty,
            player_id=777,
            default_roster_id="270012",
            lineage=_lineage(),
        )
        == ()
    )

    from scrapers.sofifa_v2 import SoFIFAParseError

    with pytest.raises(SoFIFAParseError, match="Invalid or unparseable"):
        parse_player_changelog_html(
            b"<html><body>broken</body></html>",
            player_id=123,
            default_roster_id="270012",
            lineage=_lineage(),
        )


@pytest.mark.unit
def test_incremental_pagination_persists_pages_and_resumes_without_refetching(tmp_path: Path):
    def _page(pids: list[int], next_href: str | None = None) -> bytes:
        rows = "".join(
            f'<tr><td><a href="/player/{pid}/p-{pid}/270012/">P{pid}</a></td></tr>'
            for pid in pids
        )
        pag = f'<div class="pagination"><a href="{next_href}">Next</a></div>' if next_href else ""
        return f"<html><body><table><tbody>{rows}</tbody></table>{pag}</body></html>".encode("utf-8")

    raw_store = SoFIFARawStore(tmp_path / "raw")
    attempt = {"offset_2_fails": True}
    requested_urls: list[str] = []

    def flaky_get(url: str, _timeout: float):
        requested_urls.append(url)
        query = dict(parse_qsl(urlsplit(url).query))
        if query.get("offset") == "2":
            if attempt["offset_2_fails"]:
                return 429, b"rate limited", {}
            return 200, _page([3]), {"Content-Type": "text/html"}
        return 200, _page([1, 2], next_href="/players?r=270012&offset=2"), {"Content-Type": "text/html"}

    item = PlanItem(
        item_id="players_list:270012:lg:13",
        endpoint="players_list",
        url="https://sofifa.com/players?gender=0&hl=en-US&lg%5B%5D=13&r=270012&set=true&type=all",
        scope={"roster_id": "270012", "league_id": "13", "gender": "male"},
    )
    transport = SoFIFATransport(
        http_get=flaky_get,
        min_interval_s=0.0,
        jitter_s=0.0,
        page_step=2,
        on_page=lambda it, resp, idx: raw_store.save(it, resp, attempt=idx),
        resume_raw_store=raw_store,
    )

    with pytest.raises(SoFIFATransportBlockedError):
        transport.fetch(item)
    # Page 1 MUST already be saved in raw store even though page 2 failed with 429.
    assert raw_store.has_url_and_roster(item.url, "270012")
    assert len(requested_urls) == 2

    attempt["offset_2_fails"] = False
    requested_urls.clear()
    responses = transport.fetch(item)
    assert len(responses) == 2
    # Only offset=2 was requested from network; offset=0 was served from raw_store!
    assert len(requested_urls) == 1
    assert "offset=2" in requested_urls[0]


@pytest.mark.unit
def test_periodic_checkpoint_flushing_and_final_flush(tmp_path: Path):
    cp = SoFIFACheckpointStore(tmp_path / "cp", run_id="flush-test", roster_id="270012", flush_every=3)
    for idx in range(1, 6):
        item = PlanItem(
            item_id=f"item:{idx}",
            endpoint="player_changelog",
            url=f"https://sofifa.com/player/{idx}/p/changeLog?hl=en-US",
            scope={"roster_id": "270012", "player_id": str(idx)},
        )
        cp.mark_completed(item, (f"cid-{idx}",))
        if idx < 3:
            assert not cp.path.exists()
        elif idx == 3:
            on_disk = json.loads(cp.path.read_text(encoding="utf-8"))
            assert on_disk["completed_count"] == 3
        elif idx == 5:
            on_disk = json.loads(cp.path.read_text(encoding="utf-8"))
            assert on_disk["completed_count"] == 3  # 4 and 5 buffered until flush()

    flushed = cp.flush()
    assert flushed == cp.path
    on_disk = json.loads(cp.path.read_text(encoding="utf-8"))
    assert on_disk["completed_count"] == 5
    assert cp.flush() is None


@pytest.mark.unit
def test_verify_bronze_replay_parity_fails_closed_on_tampered_bronze_row(tmp_path: Path):
    raw_store = SoFIFARawStore(tmp_path / "raw")
    writer = _sql_writer(tmp_path, "tamper")
    receipt = run_sofifa_collect(
        raw_store=raw_store,
        writer=writer,
        checkpoint_root=tmp_path / "cp",
        run_id="tamper-1",
        http_get=_fixture_http_get(),
        cadence="list",
        league_ids=[13],
        include_changelogs=False,
        min_interval_s=0.0,
        jitter_s=0.0,
        page_step=10,
        verify_parity=True,
    )
    assert receipt.status == "success"

    # Mutate one row in sofifa_player directly in Bronze.
    players = writer.scan_table(BRONZE_DATABASE, PLAYER_TABLE, row_filter={"roster_id": "270012"}).to_pylist()
    assert len(players) > 0
    tampered = dict(players[0])
    tampered["overall_rating"] = 1
    writer.commit_batch([tampered], build_write_spec(PLAYER_TABLE, roster_id="270012", mode="upsert_scope"))

    with pytest.raises(ValueError, match="Replay parity payload mismatch"):
        verify_bronze_replay_parity(
            raw_store=raw_store,
            writer=writer,
            batch_id="tamper-check",
        )
