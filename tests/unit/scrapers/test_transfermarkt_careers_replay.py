"""Offline SqlCatalog unit tests for Wave 2 careers & T1-T13 sections raw replay (#2727)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest
import trino.dbapi
from pyiceberg.catalog.sql import SqlCatalog

from dags.scripts import run_transfermarkt_careers_replay as cli
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.base.raw_pipeline import (
    FetchedResponse,
    PlanItem,
    RawRecord,
    ReplayEntry,
    run_replay,
    verify_replay_parity,
)
from scrapers.base.safe_raw import safe_gzip_decompress
from scrapers.transfermarkt import orchestrator
from scrapers.transfermarkt.careers_replay import (
    CAREER_REPLAY_ENTITIES,
    CAREER_REPLAY_TABLES,
    TransfermarktRawReplayParser,
    parse_scope_plan_to_batches,
    replay_wave2_careers,
    scope_plan_from_plan_item,
    verify_careers_readback,
)
from scrapers.transfermarkt.raw_store import RawResponseStore


class TransfermarktRawStoreAdapter:
    """RawStoreProtocol adapter backed by Transfermarkt's S3/local RawResponseStore."""

    def __init__(self, store: RawResponseStore, *, cycle_id: str) -> None:
        if not cycle_id or not cycle_id.strip():
            raise ValueError("cycle_id must not be empty")
        self.store = store
        self.cycle_id = cycle_id

    def save(
        self, item: PlanItem, response: FetchedResponse, *, attempt: int = 0
    ) -> RawRecord:
        record = self.store.store_attempt(
            url=response.url,
            body=response.body,
            status_code=response.status_code,
            headers=response.headers,
            fetched_at=response.fetched_at,
            cycle_id=self.cycle_id,
            scope_id=item.scope["scope_id"],
            endpoint=item.endpoint,
            attempt=attempt,
        )
        return RawRecord(
            capture_id=record.capture_id,
            endpoint=record.endpoint,
            url=record.url,
            status_code=record.status_code,
            body_sha256=record.content_hash,
            fetched_at=record.fetched_at,
            raw_uri=record.raw_uri,
            body=response.body,
        )

    def load(
        self, capture_id: str, *, expected_url: str | None = None
    ) -> RawRecord:
        body, record = self.store.load_capture(capture_id)
        if expected_url is not None and record.url != expected_url:
            raise ValueError(
                f"Capture {capture_id} URL mismatch: expected {expected_url}, got {record.url}"
            )
        return RawRecord(
            capture_id=record.capture_id,
            endpoint=record.endpoint,
            url=record.url,
            status_code=record.status_code,
            body_sha256=record.content_hash,
            fetched_at=record.fetched_at,
            raw_uri=record.raw_uri,
            body=body,
        )
from scrapers.transfermarkt.writer import (
    BRONZE_DB,
    CORE_PAGES_TABLE_NAME,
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
    """Guarantee 0 Trino DB-API connections across all career and T1-T13 replay tests."""
    monkeypatch.setenv("TM_WRITER_LOCK_PATH", str(tmp_path / "tm-writer.lock"))
    monkeypatch.delenv("TM_WRITER_LOCK_SHARED_FILE_ID", raising=False)

    def _forbid_trino(*args, **kwargs):
        raise AssertionError(f"Zero-Trino violation: trino.dbapi.connect called: {args} {kwargs}")

    monkeypatch.setattr(trino.dbapi, "connect", _forbid_trino)


def _make_writer(tmp_path: Path, name: str = "tm_careers") -> PyIcebergBronzeWriter:
    warehouse = tmp_path / name / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / name / "catalog.db"

    def factory():
        return SqlCatalog(
            name,
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )

    return PyIcebergBronzeWriter(catalog_factory=factory)


def _rewrite_player_id_in_stage_a_json(raw_bytes: bytes, old_pid: str, new_pid: str) -> bytes:
    text = raw_bytes.decode("utf-8").replace(f'"{old_pid}"', f'"{new_pid}"').replace(
        f"/{old_pid}", f"/{new_pid}"
    )
    return text.encode("utf-8")


def _seed_player_28003_career_in_raw_store(
    raw_store: RawResponseStore,
    *,
    cycle_id: str,
    player_id: str = "28003",
    league: str = "MLS1",
    season: str = "2627",
    edition_id: str = "2026",
    fenced_mv: bool = False,
) -> dict:
    """Seed real saved career captures (MV, transfers, T8 achievement, T5 injury, T6 absence, T9 national)."""
    scope_id = f"wave2-career-{league}-{player_id}"
    fetched_at = "2026-12-18T10:00:00.000000+00:00"

    # Real saved fixtures for player 28003 (injury, absence, national career)
    inj_raw = safe_gzip_decompress(
        (FIXTURES / "injury_sections" / "player_28003_injury.json.gz").read_bytes()
    )
    abs_raw = safe_gzip_decompress(
        (FIXTURES / "injury_sections" / "player_28003_absence.json.gz").read_bytes()
    )
    nat_raw = safe_gzip_decompress(
        (FIXTURES / "national" / "player-28003-national-career.json.gz").read_bytes()
    )
    if player_id != "28003":
        inj_raw = _rewrite_player_id_in_stage_a_json(inj_raw, "28003", player_id)
        abs_raw = _rewrite_player_id_in_stage_a_json(abs_raw, "28003", player_id)
        nat_raw = _rewrite_player_id_in_stage_a_json(nat_raw, "28003", player_id)

    ach_payload = {
        "success": True,
        "message": "ok",
        "data": {
            "aggregated": [{"id": 17, "name": "League Champion", "count": 1}],
            "achievements": [
                {
                    "id": "17",
                    "trophyId": 31,
                    "seasonId": "2025",
                    "season": {"id": 2025, "name": "2025"},
                    "club": {"name": "Inter Miami CF", "id": 69261},
                    "competition": {"id": "MLS1"},
                    "result": "Winner",
                    "details": {
                        "playerId": player_id,
                        "clubId": 69261,
                        "competitionId": "MLS1",
                    },
                }
            ],
        },
    }
    ach_raw = json.dumps(ach_payload).encode("utf-8")

    # Real stage_a_rewrite MV & transfer captures adapted to player_id URL
    mv_meta = json.loads(
        (
            STAGE_A
            / "captures"
            / "market_value_points"
            / "76099cdddae1c43066d1930ee5c23b1abcce1a19a88c4ef083d08499637bd4a0.json"
        ).read_text(encoding="utf-8")
    )
    mv_raw = _rewrite_player_id_in_stage_a_json(
        safe_gzip_decompress(
            (STAGE_A / "blobs" / f"{mv_meta['content_hash']}.body.gz").read_bytes()
        ),
        "351816",
        player_id,
    )

    tr_meta = json.loads(
        (
            STAGE_A
            / "captures"
            / "transfer_events"
            / "21be69dc9945984a9536f58ca76ccb6a38ae03022fc7fccaffe0e5f648a645b3.json"
        ).read_text(encoding="utf-8")
    )
    tr_raw = _rewrite_player_id_in_stage_a_json(
        safe_gzip_decompress(
            (STAGE_A / "blobs" / f"{tr_meta['content_hash']}.body.gz").read_bytes()
        ),
        "375800",
        player_id,
    )

    items = [
        (
            "player_achievement",
            f"https://tmapi.transfermarkt.technology/player/{player_id}/achievement",
            ach_raw,
        ),
        (
            "player_injury_history",
            f"https://tmapi.transfermarkt.technology/player/{player_id}/injury",
            inj_raw,
        ),
        (
            "player_absence_history",
            f"https://tmapi.transfermarkt.technology/player/{player_id}/absence",
            abs_raw,
        ),
        (
            "national_career",
            f"https://tmapi.transfermarkt.technology/player/{player_id}/national-career-history",
            nat_raw,
        ),
    ]
    if not fenced_mv:
        items = [
            ("market_value_points", orchestrator.mv_history_url(player_id), mv_raw),
            ("transfer_events", orchestrator.transfers_url(player_id), tr_raw),
            *items,
        ]

    captures_checkpoint: dict[str, dict] = {}
    for idx, (label, url, body) in enumerate(items):
        rec = raw_store.store_attempt(
            url=url,
            body=body,
            status_code=200,
            headers={"content-type": "application/json"},
            fetched_at=fetched_at,
            cycle_id=cycle_id,
            scope_id=scope_id,
            endpoint=label,
            attempt=idx,
        )
        captures_checkpoint[url] = {
            "label": label,
            "capture_id": rec.capture_id,
            "status": "ok",
            "status_code": 200,
        }

    return {
        "player_id": player_id,
        "league": league,
        "season": season,
        "edition_id": edition_id,
        "complete": True,
        "completed_at_utc": "2026-12-18T10:01:00+00:00",
        "captures": captures_checkpoint,
    }


def test_wave2_careers_replay_cli_parity_idempotency_and_verify_readback(tmp_path):
    writer = _make_writer(tmp_path, "wave2_cli")
    raw_store = RawResponseStore.from_uri((tmp_path / "raw").as_uri())
    cycle_id = "tm-wave2-careers-raw-20261218"

    p_full = _seed_player_28003_career_in_raw_store(
        raw_store, cycle_id=cycle_id, player_id="28003", league="MLS1"
    )
    # Fenced MV player (192279) only has the 4 tmapi endpoints in Wave 2 collector
    p_fenced = _seed_player_28003_career_in_raw_store(
        raw_store,
        cycle_id=cycle_id,
        player_id="192279",
        league="po1",  # lowercase league tests canonicalization -> PO1
        fenced_mv=True,
    )
    # Incomplete in-flight player must be skipped safely without error
    p_incomplete = {
        "player_id": "999999",
        "league": "BE1",
        "season": "2627",
        "edition_id": "2026",
        "complete": False,
        "captures": {},
    }

    wave_dir = tmp_path / "wave2"
    wave_dir.mkdir(parents=True, exist_ok=True)
    cp_path = wave_dir / "wave2-careers-raw-checkpoint.json"
    prog_path = wave_dir / "wave2-careers-bronze-progress.json"
    summary1_path = wave_dir / "summary1.json"
    cp_path.write_text(
        json.dumps({"28003": p_full, "192279": p_fenced, "999999": p_incomplete}),
        encoding="utf-8",
    )

    rc = cli.main(
        [
            "replay",
            "--wave-dir",
            str(wave_dir),
            "--cycle-id",
            cycle_id,
            "--players-per-commit",
            "2",
            "--verify-parity",
            "--summary-out",
            str(summary1_path),
        ],
        writer=writer,
        raw_store=raw_store,
    )
    assert rc == 0
    s1 = json.loads(summary1_path.read_text(encoding="utf-8"))
    assert s1["players_planned"] == 2
    assert s1["players_committed"] == 2
    assert s1["players_failed"] == 0
    assert s1["parity_checked"] == 2
    assert all(s1["rows_written_by_entity"][e] > 0 for e in CAREER_REPLAY_ENTITIES)
    assert s1["receipts_written"] == 10  # 6 for 28003 + 4 for fenced 192279

    counts_first = {
        e: writer.scan_table(BRONZE_DB, CAREER_REPLAY_TABLES[e]).num_rows
        for e in CAREER_REPLAY_ENTITIES
    }
    rec_count_first = writer.scan_table(OPS_DB, CORE_RECEIPTS_TABLE_NAME).num_rows
    assert rec_count_first == 10

    # Verify readback CLI
    assert cli.main(["verify-readback", "--wave-dir", str(wave_dir)], writer=writer) == 0

    # Repeat replay with progress file skips already verified players
    summary2_path = wave_dir / "summary2.json"
    assert (
        cli.main(
            [
                "replay",
                "--wave-dir",
                str(wave_dir),
                "--cycle-id",
                cycle_id,
                "--summary-out",
                str(summary2_path),
            ],
            writer=writer,
            raw_store=raw_store,
        )
        == 0
    )
    s2 = json.loads(summary2_path.read_text(encoding="utf-8"))
    assert s2["players_committed"] == 0
    assert s2["players_skipped"] == 2

    # Repeat with --ignore-progress --upsert-existing is idempotent (0 new rows, unchanged snapshots)
    snaps_before_upsert = {
        e: writer.load_table(BRONZE_DB, CAREER_REPLAY_TABLES[e]).current_snapshot().snapshot_id
        for e in CAREER_REPLAY_ENTITIES
    }
    summary3_path = wave_dir / "summary3.json"
    assert (
        cli.main(
            [
                "replay",
                "--wave-dir",
                str(wave_dir),
                "--cycle-id",
                cycle_id,
                "--ignore-progress",
                "--upsert-existing",
                "--summary-out",
                str(summary3_path),
            ],
            writer=writer,
            raw_store=raw_store,
        )
        == 0
    )
    s3 = json.loads(summary3_path.read_text(encoding="utf-8"))
    assert sum(s3["rows_written_by_entity"].values()) == 0
    assert s3["receipts_written"] == 0
    counts_after = {
        e: writer.scan_table(BRONZE_DB, CAREER_REPLAY_TABLES[e]).num_rows
        for e in CAREER_REPLAY_ENTITIES
    }
    snaps_after_upsert = {
        e: writer.load_table(BRONZE_DB, CAREER_REPLAY_TABLES[e]).current_snapshot().snapshot_id
        for e in CAREER_REPLAY_ENTITIES
    }
    assert counts_after == counts_first
    assert snaps_after_upsert == snaps_before_upsert

    # Status CLI
    assert cli.main(["status", "--wave-dir", str(wave_dir)], writer=writer) == 0


def test_raw_pipeline_run_replay_for_t1_t13_sections_parity_and_idempotency(tmp_path):
    """Exercise TransfermarktRawReplayParser through raw_pipeline.run_replay for T1, T4, T10, T11."""
    writer = _make_writer(tmp_path, "sections_pipeline")
    raw_store_base = RawResponseStore.from_uri((tmp_path / "raw_sections").as_uri())
    cycle_id = "tm-sections-replay-test"
    adapter = TransfermarktRawStoreAdapter(raw_store_base, cycle_id=cycle_id)
    extracted_at = "2026-12-18T14:00:00.000000+00:00"
    fetched_at = "2026-12-18T13:00:00.000000+00:00"

    ensure_core_tables(
        writer,
        (
            "club_staff_observations",
            "current_injury_observations",
            "attendance_observations",
            "club_value_observations",
        ),
        include_pages=True,
    )

    # 1. T1 club_staff (SC Paderborn 07, club_id=127)
    staff_url = "https://www.transfermarkt.com/sc-paderborn-07/mitarbeiter/verein/127"
    staff_body = (FIXTURES / "staff" / "sc-paderborn-07.html").read_bytes()
    staff_rec = raw_store_base.store_attempt(
        url=staff_url,
        body=staff_body,
        status_code=200,
        headers={},
        fetched_at=fetched_at,
        cycle_id=cycle_id,
        scope_id="tm-scope-staff-127",
        endpoint="club_staff",
        attempt=0,
    )
    staff_item = PlanItem(
        item_id="t1:club_staff:127",
        endpoint="club_staff",
        url=staff_url,
        scope={
            "league": "L2",
            "season": "2627",
            "edition_id": "2026",
            "scope_id": "tm-scope-staff-127",
        },
    )

    # 2. T4 current_injury (URU1 from stage_a_rewrite)
    inj_meta = json.loads(
        (
            STAGE_A
            / "captures"
            / "current_injury"
            / "367cd09533f4eb154cfb7c65288d93198d23724664c2afb3062808cd382a442f.json"
        ).read_text(encoding="utf-8")
    )
    inj_body = safe_gzip_decompress(
        (STAGE_A / "blobs" / f"{inj_meta['content_hash']}.body.gz").read_bytes()
    )
    inj_rec = raw_store_base.store_attempt(
        url=inj_meta["url"],
        body=inj_body,
        status_code=200,
        headers={},
        fetched_at=inj_meta["fetched_at"],
        cycle_id=cycle_id,
        scope_id="tm-scope-inj-uru1",
        endpoint="current_injury",
        attempt=0,
    )
    inj_item = PlanItem(
        item_id="t4:current_injury:URU1",
        endpoint="current_injury",
        url=inj_meta["url"],
        scope={
            "league": "URU1",
            "season": "2526",
            "edition_id": "2025",
            "scope_id": "tm-scope-inj-uru1",
        },
    )

    # 3. T10 attendance (multi-page GB1:2025)
    att_p1_url = "https://www.transfermarkt.com/premier-league/besucherzahlen/wettbewerb/GB1/saison_id/2025"
    att_p2_url = att_p1_url + "?page=2"
    att_r1 = raw_store_base.store_attempt(
        url=att_p1_url,
        body=(FIXTURES / "attendance" / "page_1.html").read_bytes(),
        status_code=200,
        headers={},
        fetched_at=fetched_at,
        cycle_id=cycle_id,
        scope_id="tm-scope-att-gb1",
        endpoint="attendance",
        attempt=0,
    )
    att_r2 = raw_store_base.store_attempt(
        url=att_p2_url,
        body=(FIXTURES / "attendance" / "page_2.html").read_bytes(),
        status_code=200,
        headers={},
        fetched_at=fetched_at,
        cycle_id=cycle_id,
        scope_id="tm-scope-att-gb1",
        endpoint="attendance",
        attempt=1,
    )
    att_item = PlanItem(
        item_id="t10:attendance:GB1:2025",
        endpoint="attendance",
        url=att_p1_url,
        scope={
            "league": "GB1",
            "competition_id": "GB1",
            "season": "2526",
            "edition_id": "2025",
            "scope_id": "tm-scope-att-gb1",
        },
        metadata={"slug": "premier-league"},
    )

    # 4. T11 club_values (VIE1)
    cv_url = "https://www.transfermarkt.com/v-league-1/marktwerteverein/wettbewerb/VIE1"
    cv_rec = raw_store_base.store_attempt(
        url=cv_url,
        body=(FIXTURES / "club_values" / "vie1-current.html").read_bytes(),
        status_code=200,
        headers={},
        fetched_at=fetched_at,
        cycle_id=cycle_id,
        scope_id="tm-scope-cv-vie1",
        endpoint="club_values",
        attempt=0,
    )
    cv_item = PlanItem(
        item_id="t11:club_values:VIE1",
        endpoint="club_values",
        url=cv_url,
        scope={
            "league": "VIE1",
            "competition_id": "VIE1",
            "season": "2526",
            "edition_id": "2025",
            "scope_id": "tm-scope-cv-vie1",
        },
        metadata={"slug": "v-league-1"},
    )

    entries = [
        ReplayEntry(item=staff_item, capture_ids=(staff_rec.capture_id,)),
        ReplayEntry(item=inj_item, capture_ids=(inj_rec.capture_id,)),
        ReplayEntry(item=att_item, capture_ids=(att_r1.capture_id, att_r2.capture_id)),
        ReplayEntry(item=cv_item, capture_ids=(cv_rec.capture_id,)),
    ]
    parser = TransfermarktRawReplayParser(
        cycle_id=cycle_id,
        universe_version="tm-sections-u1",
        extracted_at=extracted_at,
    )

    # Parity check vs direct CoreRun batches for every entry
    for entry in entries:
        loaded = tuple(adapter.load(cid) for cid in entry.capture_ids)
        direct_batches, _, _ = parse_scope_plan_to_batches(
            scope_plan_from_plan_item(entry.item, cycle_id=cycle_id),
            loaded,
            universe_version="tm-sections-u1",
            extracted_at=extracted_at,
        )
        replay_batches = parser.parse(entry.item, loaded)
        summary = verify_replay_parity(direct_batches, replay_batches)
        assert summary

    rep1 = run_replay(
        entries,
        raw_store=adapter,
        parser=parser,
        writer=writer,
    )
    assert rep1.failed == 0
    assert rep1.committed_tables > 0
    assert writer.scan_table(BRONZE_DB, "transfermarkt_club_staff_observations").num_rows > 0
    assert writer.scan_table(BRONZE_DB, "transfermarkt_current_injury_observations").num_rows > 0
    assert writer.scan_table(BRONZE_DB, "transfermarkt_attendance_observations").num_rows > 0
    assert writer.scan_table(BRONZE_DB, "transfermarkt_club_value_observations").num_rows > 0
    assert writer.scan_table(OPS_DB, CORE_PAGES_TABLE_NAME).num_rows == 2

    # Second replay pass is 100% idempotent (0 committed_tables, all skipped_idempotent)
    rep2 = run_replay(
        entries,
        raw_store=adapter,
        parser=parser,
        writer=writer,
    )
    assert rep2.failed == 0
    assert rep2.committed_tables == 0
    assert rep2.skipped_idempotent_tables == rep1.committed_tables


def test_build_wave2_career_plans_does_not_fast_skip_partial_entity_coverage(tmp_path):
    from scrapers.transfermarkt.careers_replay import (
        CAREER_REPLAY_ENTITIES,
        TMAPI_CAREER_ENTITIES,
        build_wave2_career_plans,
    )

    store = RawResponseStore.from_uri((tmp_path / "raw").as_uri())
    checkpoint = {
        "7": _seed_player_28003_career_in_raw_store(
            store,
            cycle_id="cycle-fast-skip",
            player_id="7",
            league="GB1",
            season="2526",
            edition_id="2025",
            fenced_mv=False,
        ),
        "192279": _seed_player_28003_career_in_raw_store(
            store,
            cycle_id="cycle-fast-skip",
            player_id="192279",
            league="GB1",
            season="2526",
            edition_id="2025",
            fenced_mv=True,
        ),
    }

    # Partial legacy receipts (missing injury/absence/national) must NOT be skipped
    partial = {
        "7": {"market_value_points", "transfer_events", "achievement_observations"},
        "192279": {"achievement_observations"},
    }
    planned = build_wave2_career_plans(checkpoint, existing_player_entities=partial)
    assert [p.player_id for p in planned] == ["7", "192279"]

    # Complete receipt coverage skips both players
    complete = {
        "7": set(CAREER_REPLAY_ENTITIES),
        "192279": set(TMAPI_CAREER_ENTITIES),
    }
    assert build_wave2_career_plans(checkpoint, existing_player_entities=complete) == []


def test_wave2_careers_replay_uses_single_snapshot_per_entity_and_handles_overlap(tmp_path, caplog):
    """Multi-player chunk must commit 1 snapshot per entity (even with pre-existing overlap)."""
    writer = _make_writer(tmp_path, "batched_upsert")
    raw_store = RawResponseStore.from_uri((tmp_path / "raw").as_uri())

    # 1. Pre-seed player 28003 under a Wave-1 cycle_id (simulating cross-cycle overlap)
    p1_w1 = _seed_player_28003_career_in_raw_store(
        raw_store, cycle_id="tm-wave1-careers", player_id="28003", league="MLS1"
    )
    res_w1 = replay_wave2_careers(
        careers_checkpoint={"28003": p1_w1},
        raw_store=raw_store,
        writer=writer,
        cycle_id="tm-wave1-careers",
    )
    assert res_w1.players_committed == 1

    # 2. Replay Wave 2 chunk with overlapping 28003 + fresh 192279 (with all 6 captures) + fresh 28004
    #    + invalid complete=True entry (non-200 status_code)
    cycle_w2 = "tm-wave2-careers-raw-20261218"
    p1_w2 = _seed_player_28003_career_in_raw_store(
        raw_store, cycle_id=cycle_w2, player_id="28003", league="MLS1"
    )
    p2_full = _seed_player_28003_career_in_raw_store(
        raw_store, cycle_id=cycle_w2, player_id="192279", league="PO1", fenced_mv=False
    )
    p3_full = _seed_player_28003_career_in_raw_store(
        raw_store, cycle_id=cycle_w2, player_id="28004", league="BE1", fenced_mv=False
    )
    p_invalid = _seed_player_28003_career_in_raw_store(
        raw_store, cycle_id=cycle_w2, player_id="999001", league="NL1", fenced_mv=False
    )
    # Corrupt one required capture to status_code=404 while leaving complete=True
    first_url = next(iter(p_invalid["captures"]))
    p_invalid["captures"][first_url]["status_code"] = 404

    with caplog.at_level("WARNING"):
        res_w2 = replay_wave2_careers(
            careers_checkpoint={
                "28003": p1_w2,
                "192279": p2_full,
                "28004": p3_full,
                "999001": p_invalid,
            },
            raw_store=raw_store,
            writer=writer,
            cycle_id=cycle_w2,
            players_per_commit=10,
        )

    assert res_w2.players_planned == 3
    assert res_w2.players_committed == 3
    assert res_w2.players_failed == 0
    assert res_w2.players_invalid_complete == 1
    assert "999001" in caplog.text
    # Exactly 1 commit per entity (6) + 1 receipts commit = 7 commits total (NOT 3 * 6 = 18+)
    assert res_w2.commits_executed == len(CAREER_REPLAY_ENTITIES) + 1
    # Player 192279 with all 6 captures gets MV & transfers replayed too (6 receipts)
    assert res_w2.receipts_written == 18

    # Verify achievement_observations scope (recipient_type/recipient_id) has all 3 distinct players
    ach_tbl = writer.scan_table(BRONZE_DB, CAREER_REPLAY_TABLES["achievement_observations"])
    assert set(ach_tbl["recipient_id"].to_pylist()) == {"28003", "192279", "28004"}
    assert set(ach_tbl["recipient_type"].to_pylist()) == {"player"}


def test_wave2_careers_replay_parallel_matches_serial_results(tmp_path):
    """Parallel IO + CPU replay must match serial replay rows, receipts, and result order."""
    raw_store = RawResponseStore.from_uri((tmp_path / "raw").as_uri())
    cycle = "tm-wave2-parallel-parity"
    checkpoint = {
        "28003": _seed_player_28003_career_in_raw_store(
            raw_store, cycle_id=cycle, player_id="28003", league="MLS1"
        ),
        "192279": _seed_player_28003_career_in_raw_store(
            raw_store, cycle_id=cycle, player_id="192279", league="PO1", fenced_mv=False
        ),
        "28004": _seed_player_28003_career_in_raw_store(
            raw_store, cycle_id=cycle, player_id="28004", league="BE1", fenced_mv=False
        ),
    }

    w_serial = _make_writer(tmp_path, "serial")
    res_serial = replay_wave2_careers(
        careers_checkpoint=checkpoint,
        raw_store=raw_store,
        writer=w_serial,
        cycle_id=cycle,
        players_per_commit=10,
        io_workers=1,
        parse_workers=1,
    )

    w_parallel = _make_writer(tmp_path, "parallel")
    res_parallel = replay_wave2_careers(
        careers_checkpoint=checkpoint,
        raw_store=raw_store,
        writer=w_parallel,
        cycle_id=cycle,
        players_per_commit=10,
        io_workers=4,
        parse_workers=2,
    )

    assert res_parallel.players_committed == res_serial.players_committed == 3
    assert res_parallel.players_failed == 0
    assert res_parallel.commits_executed == res_serial.commits_executed
    assert res_parallel.receipts_written == res_serial.receipts_written
    assert dict(res_parallel.rows_written_by_entity) == dict(res_serial.rows_written_by_entity)
    assert [r.player_id for r in res_parallel.results] == [r.player_id for r in res_serial.results]
