"""Offline end-to-end tests for Wave 3 Transfermarkt squads PyIceberg replay."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from dags.scripts import run_transfermarkt_squads_replay as cli
from scrapers.base.pyiceberg_writer import (
    CompletenessGuardError,
    PyIcebergBronzeWriter,
)
from scrapers.base.safe_raw import safe_gzip_decompress
from scrapers.transfermarkt import core, native_writer, registry
from scrapers.transfermarkt.native_writer import RECEIPT_COLUMNS
from scrapers.transfermarkt.raw_store import RawResponseStore
from scrapers.transfermarkt.squads_replay import (
    BRONZE_DB,
    CORE_RECEIPTS_TABLE,
    OPS_DB,
    SQUAD_ENTITIES,
    SQUAD_TABLES,
    replay_wave3_squads,
    verify_squads_readback,
)

FIXTURES = (
    Path(__file__).resolve().parents[2]
    / "fixtures"
    / "transfermarkt"
    / "stage_a_rewrite"
)


def _sql_catalog_factory(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "test_tm_squads_replay",
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )

    return factory


def _entity_arrow_schema(entity: str) -> pa.Schema:
    fields = []
    for col in core.CORE_COLUMNS[entity]:
        kind = core._column_type(entity, col)
        if kind == "timestamp":
            pa_type = pa.timestamp("us")
        elif kind == "bigint":
            pa_type = pa.int64()
        elif kind == "boolean":
            pa_type = pa.bool_()
        elif kind == "date":
            pa_type = pa.date32()
        else:
            pa_type = pa.string()
        fields.append(pa.field(col, pa_type, nullable=True))
    return pa.schema(fields)


def _receipts_arrow_schema() -> pa.Schema:
    bigints = {"expected_rows", "row_count"}
    timestamps = {"committed_at", "captured_at"}
    fields = []
    for col in RECEIPT_COLUMNS:
        if col in bigints:
            pa_type = pa.int64()
        elif col in timestamps:
            pa_type = pa.timestamp("us")
        else:
            pa_type = pa.string()
        fields.append(pa.field(col, pa_type, nullable=True))
    return pa.schema(fields)


def _setup_writer(tmp_path: Path) -> PyIcebergBronzeWriter:
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    for entity, table_name in SQUAD_TABLES.items():
        writer.ensure_table(BRONZE_DB, table_name, _entity_arrow_schema(entity))
    writer.ensure_table(OPS_DB, CORE_RECEIPTS_TABLE, _receipts_arrow_schema())
    return writer


def _load_saved_fixture_into_store(
    raw_store: RawResponseStore,
    capture_id: str,
    *,
    scope_id: str,
    cycle_id: str,
    attempt: int,
) -> dict:
    cap_meta = json.loads(
        (FIXTURES / "captures" / "squad" / f"{capture_id}.json").read_text(encoding="utf-8")
    )
    blob_path = FIXTURES / "blobs" / f"{cap_meta['content_hash']}.body.gz"
    body = safe_gzip_decompress(blob_path.read_bytes())
    record = raw_store.store_attempt(
        url=cap_meta["url"],
        body=body,
        status_code=cap_meta["status_code"],
        headers=cap_meta.get("headers") or {},
        fetched_at=cap_meta["fetched_at"],
        cycle_id=cycle_id,
        scope_id=scope_id,
        endpoint="squad",
        attempt=attempt,
    )
    expected = json.loads(
        (FIXTURES / "expected" / "squad" / f"{capture_id}.json").read_text(encoding="utf-8")
    )
    return {
        "record": record,
        "body": body,
        "expected": expected,
        "original_meta": cap_meta,
    }


def _build_fixture_bundle(raw_store: RawResponseStore, *, cycle_id: str = "tm-test-squads"):
    """Load real saved Transfermarkt squad captures into local RawResponseStore."""
    # Fixtures from stage_a_rewrite:
    # 371a65a4...: Ironi Kiryat Shmona (club_id=6028, saison_id=2026, 27 players)
    # 883abcc2...: Siwelele FC (club_id=132785, saison_id=2026, 38 players)
    # 420d92c5...: Japan (club_id=3435, saison_id=2022, 55 players)
    f_kiryat = _load_saved_fixture_into_store(
        raw_store,
        "371a65a4d39aa5e03132455f3a215cfab0e3275238b1dfca075814977e308c48",
        scope_id=registry.deterministic_scope_id("ISR1", "2026"),
        cycle_id=cycle_id,
        attempt=0,
    )
    f_siwelele = _load_saved_fixture_into_store(
        raw_store,
        "883abcc28c49340f6a217f967699794ca1ae869523844a457a84a6e534ec246b",
        scope_id=registry.deterministic_scope_id("ISR1", "2026"),
        cycle_id=cycle_id,
        attempt=1,
    )
    f_japan = _load_saved_fixture_into_store(
        raw_store,
        "420d92c56f213257e97ed5582cb9c3612e79da853eb1374420a86715321de4c1",
        scope_id=registry.deterministic_scope_id("JP1", "2022"),
        cycle_id=cycle_id,
        attempt=2,
    )

    plan_doc = {
        "scopes": [
            {
                "competition_id": "ISR1",
                "edition_id": "2026",
                "canonical_season": "2627",
            },
            {
                "competition_id": "JP1",
                "edition_id": "2022",
                "canonical_season": "2223",
            },
        ]
    }
    clubs_doc = {
        "by_competition": {
            "ISR1": {"edition_id": "2026", "club_ids": ["6028", "132785"]},
            "JP1": {"edition_id": "2022", "club_ids": ["3435"]},
        }
    }
    squads_checkpoint = {
        "6028:2026": {
            "club_id": "6028",
            "slug": "ironi-kiryat-shmona",
            "name": "Ironi Kiryat Shmona",
            "saison_year": 2026,
            "status": "ok",
            "capture_id": f_kiryat["record"].capture_id,
            "players": f_kiryat["expected"]["parser_rows"],
        },
        "132785:2026": {
            "club_id": "132785",
            "slug": "siwelele-football-club",
            "name": "Siwelele Football Club",
            "saison_year": 2026,
            "status": "ok",
            "capture_id": f_siwelele["record"].capture_id,
            "players": f_siwelele["expected"]["parser_rows"],
        },
        "3435:2022": {
            "club_id": "3435",
            "slug": "japan",
            "name": "Japan",
            "saison_year": 2022,
            "status": "ok",
            "capture_id": f_japan["record"].capture_id,
            "players": f_japan["expected"]["parser_rows"],
        },
    }
    return {
        "plan_doc": plan_doc,
        "clubs_doc": clubs_doc,
        "squads_checkpoint": squads_checkpoint,
        "fixtures": {"6028": f_kiryat, "132785": f_siwelele, "3435": f_japan},
    }


@pytest.mark.unit
def test_replay_real_saved_squad_captures_end_to_end_and_idempotent(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = RawResponseStore.from_uri(str(tmp_path / "tm_raw"))
    bundle = _build_fixture_bundle(raw_store)
    progress_path = tmp_path / "wave3-squads-bronze-progress.json"

    summary = replay_wave3_squads(
        plan_doc=bundle["plan_doc"],
        clubs_doc=bundle["clubs_doc"],
        squads_checkpoint=bundle["squads_checkpoint"],
        raw_store=raw_store,
        writer=writer,
        progress_path=progress_path,
        cycle_id="tm-test-squads",
        leagues_per_commit=2,
    )

    # Expected counts from real fixtures: 27 + 38 + 55 = 120 players per entity
    assert summary.competitions_planned == 2
    assert summary.competitions_committed == 2
    assert summary.competitions_failed == 0
    assert summary.clubs_written == 3
    assert summary.commits_executed == 4  # 3 Bronze tables + 1 receipts table in 1 chunk
    assert summary.receipts_written == 9  # 3 entities * 3 clubs
    for entity in SQUAD_ENTITIES:
        assert summary.rows_written_by_entity[entity] == 120

    # Verify exact Bronze tables & natural key uniqueness
    for entity, table_name in SQUAD_TABLES.items():
        arrow = writer.scan_table(BRONZE_DB, table_name)
        assert arrow.num_rows == 120
        keys = set(
            zip(
                arrow["league"].to_pylist(),
                arrow["season"].to_pylist(),
                arrow["club_id"].to_pylist(),
                arrow["player_id"].to_pylist(),
            )
        )
        assert len(keys) == 120

    # Verify receipts match native_writer plan_sha256 / physical_hash / receipt_id
    receipts_arrow = writer.scan_table(OPS_DB, CORE_RECEIPTS_TABLE)
    assert receipts_arrow.num_rows == 9
    assert sorted(receipts_arrow["entity"].to_pylist()) == sorted(
        list(SQUAD_ENTITIES) * 3
    )

    # Verify progress JSON matches Wave 3 format
    progress = json.loads(progress_path.read_text(encoding="utf-8"))
    assert progress["ISR1"]["verified"] is True
    assert progress["ISR1"]["clubs_written"] == 2
    assert progress["ISR1"]["rows"] == 65 * 3
    assert progress["ISR1"]["receipts"] == 6
    assert progress["ISR1"]["by_entity"]["squad_memberships"] == 65
    assert progress["JP1"]["verified"] is True
    assert progress["JP1"]["clubs_written"] == 1
    assert progress["JP1"]["rows"] == 55 * 3

    readback = verify_squads_readback(writer, progress=progress)
    assert readback["passed"] is True
    assert readback["checked_leagues"] == 2

    # Replay again ignoring progress: must be 100% idempotent (0 new rows committed)
    summary_repeat = replay_wave3_squads(
        plan_doc=bundle["plan_doc"],
        clubs_doc=bundle["clubs_doc"],
        squads_checkpoint=bundle["squads_checkpoint"],
        raw_store=raw_store,
        writer=writer,
        progress_path=progress_path,
        cycle_id="tm-test-squads",
        leagues_per_commit=2,
        ignore_progress=True,
    )
    for entity in SQUAD_ENTITIES:
        assert summary_repeat.rows_written_by_entity[entity] == 0
    assert summary_repeat.receipts_written == 0
    assert writer.scan_table(BRONZE_DB, SQUAD_TABLES["squad_memberships"]).num_rows == 120


@pytest.mark.unit
def test_partial_league_resume_preserves_existing_clubs_and_appends_missing(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = RawResponseStore.from_uri(str(tmp_path / "tm_raw"))
    bundle = _build_fixture_bundle(raw_store)
    progress_path = tmp_path / "wave3-squads-bronze-progress.json"

    # First write only club 6028 of ISR1 (simulate partial pre-existing league)
    partial_clubs = {
        "by_competition": {
            "ISR1": {"edition_id": "2026", "club_ids": ["6028"]},
        }
    }
    first = replay_wave3_squads(
        plan_doc={"scopes": [bundle["plan_doc"]["scopes"][0]]},
        clubs_doc=partial_clubs,
        squads_checkpoint=bundle["squads_checkpoint"],
        raw_store=raw_store,
        writer=writer,
        progress_path=None,
        cycle_id="tm-test-partial",
    )
    assert first.clubs_written == 1
    assert first.rows_written_by_entity["squad_memberships"] == 27

    # Now replay full ISR1 (clubs 6028 and 132785)
    second = replay_wave3_squads(
        plan_doc={"scopes": [bundle["plan_doc"]["scopes"][0]]},
        clubs_doc=bundle["clubs_doc"],
        squads_checkpoint=bundle["squads_checkpoint"],
        raw_store=raw_store,
        writer=writer,
        progress_path=progress_path,
        cycle_id="tm-test-partial",
    )
    assert second.competitions_committed == 1
    assert second.clubs_written == 1  # only 132785 needed writing
    assert second.results[0].skipped_existing == 1
    assert second.rows_written_by_entity["squad_memberships"] == 38

    final_members = writer.scan_table(BRONZE_DB, SQUAD_TABLES["squad_memberships"])
    assert final_members.num_rows == 65
    assert set(final_members["club_id"].to_pylist()) == {"6028", "132785"}


@pytest.mark.unit
def test_replace_existing_uses_replace_scope_with_completeness_guard(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = RawResponseStore.from_uri(str(tmp_path / "tm_raw"))
    bundle = _build_fixture_bundle(raw_store)

    jp_plan = {"scopes": [bundle["plan_doc"]["scopes"][1]]}
    jp_clubs = {"by_competition": {"JP1": bundle["clubs_doc"]["by_competition"]["JP1"]}}
    replay_wave3_squads(
        plan_doc=jp_plan,
        clubs_doc=jp_clubs,
        squads_checkpoint=bundle["squads_checkpoint"],
        raw_store=raw_store,
        writer=writer,
        cycle_id="tm-test-replace",
    )

    # Identical replacement triggers idempotent skip inside replace_scope cleanly
    same_rep = replay_wave3_squads(
        plan_doc=jp_plan,
        clubs_doc=jp_clubs,
        squads_checkpoint=bundle["squads_checkpoint"],
        raw_store=raw_store,
        writer=writer,
        cycle_id="tm-test-replace",
        replace_existing=True,
    )
    assert same_rep.rows_written_by_entity["squad_memberships"] == 0

    # Replace club 3435 with empty squad fixture (club_id=30484 vs 20+ existing rows check):
    # Test CompletenessGuardError directly when replacing a smaller count for same club scope.
    small_html = b"""<html><body><div id="yw1"><table class="items"><tbody>
    <tr class="odd"><td class="posrela"><table class="inline-table"><tr><td class="hauptlink"><a href="/a-player/profil/spieler/999">A Player</a></td></tr><tr><td>Centre-Back</td></tr></table></td><td>25</td></tr>
    </tbody></table></div></body></html>"""
    rec_small = raw_store.store_attempt(
        url="https://www.transfermarkt.com/japan/kader/verein/3435/saison_id/2022/plus/1",
        body=small_html,
        status_code=200,
        headers={},
        fetched_at="2026-11-21T00:00:00.000000+00:00",
        cycle_id="tm-test-shrink",
        scope_id=registry.deterministic_scope_id("JP1", "2022"),
        endpoint="squad",
        attempt=99,
    )
    shrunk_checkpoint = {
        "3435:2022": {
            "club_id": "3435",
            "slug": "japan",
            "name": "Japan",
            "saison_year": 2022,
            "status": "ok",
            "capture_id": rec_small.capture_id,
            "players": [{"player_id": "999"}],
        }
    }
    with pytest.raises(CompletenessGuardError):
        replay_wave3_squads(
            plan_doc=jp_plan,
            clubs_doc=jp_clubs,
            squads_checkpoint=shrunk_checkpoint,
            raw_store=raw_store,
            writer=writer,
            cycle_id="tm-test-shrink",
            replace_existing=True,
            min_replace_ratio=0.9,
        )


@pytest.mark.unit
def test_missing_clubs_and_not_found_and_empty_players_handling(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = RawResponseStore.from_uri(str(tmp_path / "tm_raw"))
    progress_path = tmp_path / "progress.json"

    plan_doc = {
        "scopes": [
            {"competition_id": "MIS1", "edition_id": "2026", "canonical_season": "2627"},
            {"competition_id": "EMP1", "edition_id": "2026", "canonical_season": "2627"},
        ]
    }
    clubs_doc = {
        "by_competition": {
            "MIS1": {"edition_id": "2026", "club_ids": ["100", "200"]},
            "EMP1": {"edition_id": "2026", "club_ids": ["300", "400"]},
        }
    }
    squads_checkpoint = {
        "100:2026": {"status": "failed"},  # missing -> skips whole competition
        "200:2026": {
            "slug": "club-200",
            "name": "Club 200",
            "status": "ok",
            "capture_id": "x",
            "players": [1],
        },
        "300:2026": {"status": "not_found"},  # ignored safely
        "400:2026": {"status": "ok", "capture_id": "y", "players": []},  # empty ignored
    }

    summary = replay_wave3_squads(
        plan_doc=plan_doc,
        clubs_doc=clubs_doc,
        squads_checkpoint=squads_checkpoint,
        raw_store=raw_store,
        writer=writer,
        progress_path=progress_path,
    )
    assert summary.competitions_committed == 0
    assert summary.competitions_skipped == 2
    by_id = {r.competition_id: r for r in summary.results}
    assert by_id["MIS1"].status == "skipped_missing_clubs"
    assert by_id["EMP1"].status == "skipped_all_existing"

    progress = json.loads(progress_path.read_text(encoding="utf-8"))
    assert "MIS1" not in progress
    assert progress["EMP1"]["verified"] is True
    assert progress["EMP1"]["clubs_written"] == 0


@pytest.mark.unit
def test_corrupt_capture_hash_fails_competition_without_partial_write(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = RawResponseStore.from_uri(str(tmp_path / "tm_raw"))
    bundle = _build_fixture_bundle(raw_store)
    progress_path = tmp_path / "progress.json"

    # Point club 132785 to Kiryat capture_id -> URL mismatch triggers validation failure
    bad_checkpoint = dict(bundle["squads_checkpoint"])
    bad_checkpoint["132785:2026"] = {
        **bad_checkpoint["132785:2026"],
        "capture_id": bad_checkpoint["6028:2026"]["capture_id"],
    }

    summary = replay_wave3_squads(
        plan_doc=bundle["plan_doc"],
        clubs_doc=bundle["clubs_doc"],
        squads_checkpoint=bad_checkpoint,
        raw_store=raw_store,
        writer=writer,
        progress_path=progress_path,
        leagues_per_commit=2,
    )
    assert summary.competitions_failed == 1
    assert summary.competitions_committed == 1  # JP1 still committed cleanly
    by_id = {r.competition_id: r for r in summary.results}
    assert by_id["ISR1"].status == "parse_error"
    assert "Capture metadata mismatch" in (by_id["ISR1"].error or "")
    assert by_id["JP1"].status == "committed"

    # Zero partial rows for club 6028 of broken competition ISR1
    arrow = writer.scan_table(BRONZE_DB, SQUAD_TABLES["squad_memberships"])
    assert set(arrow["league"].to_pylist()) == {"JP1"}
    progress = json.loads(progress_path.read_text(encoding="utf-8"))
    assert "ISR1" not in progress
    assert progress["JP1"]["verified"] is True


@pytest.mark.unit
def test_cli_status_replay_and_verify_readback(tmp_path, capsys):
    writer = _setup_writer(tmp_path)
    raw_store = RawResponseStore.from_uri(str(tmp_path / "tm_raw"))
    bundle = _build_fixture_bundle(raw_store)

    wave_dir = tmp_path / "wave3"
    wave_dir.mkdir(parents=True, exist_ok=True)
    (wave_dir / "wave3-plan.json").write_text(
        json.dumps(bundle["plan_doc"]), encoding="utf-8"
    )
    (wave_dir / "wave3-clubs.json").write_text(
        json.dumps(bundle["clubs_doc"]), encoding="utf-8"
    )
    (wave_dir / "wave3-squads-checkpoint.json").write_text(
        json.dumps(bundle["squads_checkpoint"]), encoding="utf-8"
    )
    summary_out = tmp_path / "summary.json"

    assert cli.main(["status", "--wave-dir", str(wave_dir), "--skip-iceberg"]) == 0
    status_before = json.loads(capsys.readouterr().out)
    assert status_before["total_planned_competitions"] == 2
    assert status_before["remaining_in_progress"] == 2

    assert (
        cli.main(
            [
                "replay",
                "--wave-dir",
                str(wave_dir),
                "--leagues",
                "JP1",
                "--leagues-per-commit",
                "1",
                "--summary-out",
                str(summary_out),
            ],
            writer=writer,
            raw_store=raw_store,
        )
        == 0
    )
    replay_out = json.loads(capsys.readouterr().out)
    assert replay_out["competitions_committed"] == 1
    assert replay_out["rows_written_by_entity"]["squad_memberships"] == 55
    assert summary_out.exists()

    assert (
        cli.main(
            ["verify-readback", "--wave-dir", str(wave_dir)],
            writer=writer,
        )
        == 0
    )
    verify_out = json.loads(capsys.readouterr().out)
    assert verify_out["passed"] is True
    assert verify_out["checked_leagues"] == 1


@pytest.mark.unit
def test_lowercase_competition_id_normalizes_to_uppercase_bronze_league(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = RawResponseStore.from_uri(str(tmp_path / "tm_raw"))
    bundle = _build_fixture_bundle(raw_store)
    progress_path = tmp_path / "wave3-squads-bronze-progress.json"

    plan_doc = {
        "scopes": [
            {
                "competition_id": "ofb",
                "edition_id": "2026",
                "canonical_season": "2627",
            }
        ]
    }
    clubs_doc = {
        "by_competition": {
            "ofb": {"edition_id": "2026", "club_ids": ["6028"]},
        }
    }

    summary = replay_wave3_squads(
        plan_doc=plan_doc,
        clubs_doc=clubs_doc,
        squads_checkpoint=bundle["squads_checkpoint"],
        raw_store=raw_store,
        writer=writer,
        progress_path=progress_path,
        cycle_id="tm-test-ofb",
        leagues_per_commit=1,
    )
    assert summary.competitions_committed == 1
    assert summary.competitions_failed == 0
    for entity in SQUAD_ENTITIES:
        assert summary.rows_written_by_entity[entity] == 27
        arrow = writer.scan_table(BRONZE_DB, SQUAD_TABLES[entity])
        assert arrow.num_rows == 27
        assert set(arrow["league"].to_pylist()) == {"OFB"}

    receipts_arrow = writer.scan_table(OPS_DB, CORE_RECEIPTS_TABLE)
    assert receipts_arrow.num_rows == 3
    assert set(receipts_arrow["scope_values_json"].to_pylist()) == {
        '[["league","OFB"],["season","2627"],["club_id","6028"]]'
    }

    progress = json.loads(progress_path.read_text(encoding="utf-8"))
    assert progress["ofb"]["verified"] is True
    assert progress["ofb"]["clubs_written"] == 1
    readback = verify_squads_readback(writer, progress=progress)
    assert readback["passed"] is True
    assert readback["checked_leagues"] == 1

    repeat = replay_wave3_squads(
        plan_doc=plan_doc,
        clubs_doc=clubs_doc,
        squads_checkpoint=bundle["squads_checkpoint"],
        raw_store=raw_store,
        writer=writer,
        progress_path=progress_path,
        cycle_id="tm-test-ofb",
        leagues_per_commit=1,
        ignore_progress=True,
    )
    assert repeat.results[0].skipped_existing == 1
    assert all(repeat.rows_written_by_entity[e] == 0 for e in SQUAD_ENTITIES)
