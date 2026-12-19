"""Offline SqlCatalog unit tests for Zero-Trino Transfermarkt PyIceberg writer, core CLI, and discovery (#2727)."""

from __future__ import annotations

import gzip
import hashlib
import importlib.util
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pytest
import trino.dbapi
from pyiceberg.catalog.sql import SqlCatalog

from dags.scripts import run_transfermarkt_core as core_cli
from scrapers.base.pyiceberg_writer import (
    CompletenessGuardError,
    PyIcebergBronzeWriter,
    WriteSpec,
)
from scrapers.base.safe_raw import safe_gzip_decompress
from scrapers.transfermarkt import core, orchestrator, sections
from scrapers.transfermarkt.core import ScopeContext, SourceCapture
from scrapers.transfermarkt.registry import (
    AgeCategory,
    ClassificationEvidence,
    CompetitionRecord,
    CompetitionType,
    EditionRecord,
    EvidenceOrigin,
    Gender,
    RegistryPage,
    SeasonFormat,
    TeamType,
)
from scrapers.transfermarkt.writer import (
    BRONZE_DB,
    CORE_PAGES_TABLE_NAME,
    CORE_RECEIPTS_TABLE_NAME,
    DISCOVERY_COMPETITIONS_TABLE_NAME,
    DISCOVERY_EDITIONS_TABLE_NAME,
    OPS_DB,
    SILVER_DB,
    StaleTransfermarktWrite,
    TransfermarktIcebergWriter,
    entity_arrow_schema,
    guard_cached_frames,
    guard_frames,
    write_core_bundle_pyiceberg,
)

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "transfermarkt"
STAGE_A = FIXTURES / "stage_a_rewrite"
DISCOVERY_SCRIPT = ROOT / "dags" / "scripts" / "run_transfermarkt_discovery.py"


@pytest.fixture(autouse=True)
def forbid_trino_and_isolate_lock(monkeypatch, tmp_path):
    """Guarantee 0 Trino DB-API connections and isolate writer lock path."""
    monkeypatch.setenv("TM_WRITER_LOCK_PATH", str(tmp_path / "tm-writer.lock"))
    monkeypatch.delenv("TM_WRITER_LOCK_SHARED_FILE_ID", raising=False)

    def _forbid_trino(*args, **kwargs):
        raise AssertionError(
            f"Zero-Trino violation: trino.dbapi.connect called with args={args} kwargs={kwargs}"
        )

    monkeypatch.setattr(trino.dbapi, "connect", _forbid_trino)


def _make_pyiceberg_writer(tmp_path: Path, name: str = "tm_zero_trino") -> PyIcebergBronzeWriter:
    warehouse = tmp_path / name / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / name / "catalog.db"

    def factory():
        return SqlCatalog(
            name,
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )

    return PyIcebergBronzeWriter(catalog_factory=factory)


def _load_stage_a_capture(endpoint: str, capture_id: str) -> tuple[dict, bytes]:
    meta = json.loads(
        (STAGE_A / "captures" / endpoint / f"{capture_id}.json").read_text(encoding="utf-8")
    )
    blob = STAGE_A / "blobs" / f"{meta['content_hash']}.body.gz"
    body = safe_gzip_decompress(blob.read_bytes())
    return meta, body


def _write_offline_fixture_package(dest: Path, entries: list[tuple[dict, bytes]]) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    blobs_dir = dest / "blobs"
    blobs_dir.mkdir(exist_ok=True)
    manifest_items = []
    for meta, body in entries:
        endpoint = meta["endpoint"]
        capture_id = meta["capture_id"]
        content_hash = hashlib.sha256(body).hexdigest()
        record = {**meta, "content_hash": content_hash}
        cap_dir = dest / "captures" / endpoint
        cap_dir.mkdir(parents=True, exist_ok=True)
        cap_file = cap_dir / f"{capture_id}.json"
        cap_file.write_text(json.dumps(record), encoding="utf-8")
        blob_rel = f"blobs/{content_hash}.body.gz"
        (dest / blob_rel).write_bytes(gzip.compress(body, mtime=0))
        manifest_items.append(
            {
                "endpoint": endpoint,
                "capture_id": capture_id,
                "capture_file": f"captures/{endpoint}/{capture_id}.json",
                "blob_file": blob_rel,
            }
        )
    (dest / "manifest.json").write_text(
        json.dumps({"fixtures": manifest_items}), encoding="utf-8"
    )


def test_entity_arrow_schemas_cover_all_35_core_and_t1_t13_entities():
    assert len(core.CORE_ENTITIES) >= 35
    for entity in core.CORE_ENTITIES:
        schema = entity_arrow_schema(entity)
        assert tuple(schema.names) == core.CORE_COLUMNS[entity]


def test_write_core_bundle_pyiceberg_multipage_attendance_and_stale_and_completeness_guards(tmp_path):
    py_writer = _make_pyiceberg_writer(tmp_path, "attendance_bundle")
    start_url = "https://www.transfermarkt.com/premier-league/besucherzahlen/wettbewerb/GB1/saison_id/2025"
    page2_url = start_url + "?page=2"
    p1_bytes = (FIXTURES / "attendance" / "page_1.html").read_bytes()
    p2_bytes = (FIXTURES / "attendance" / "page_2.html").read_bytes()

    t1 = "2026-11-20T12:00:00.000000+00:00"
    t2 = "2026-11-20T12:05:00.000000+00:00"
    extracted = "2026-11-20T12:10:00.000000+00:00"

    def make_captures(clock1: str, clock2: str):
        c1 = SourceCapture(
            url=start_url,
            endpoint="attendance",
            body=p1_bytes,
            capture_id=hashlib.sha256((clock1 + ":1").encode()).hexdigest(),
            body_hash=hashlib.sha256(p1_bytes).hexdigest(),
            captured_at=clock1,
        )
        c2 = SourceCapture(
            url=page2_url,
            endpoint="attendance",
            body=p2_bytes,
            capture_id=hashlib.sha256((clock2 + ":2").encode()).hexdigest(),
            body_hash=hashlib.sha256(p2_bytes).hexdigest(),
            captured_at=clock2,
        )
        return (c1, c2)

    scope = ScopeContext(
        league="GB1",
        season="2526",
        scope_id="tm-scope-gb1-2025",
        cycle_id="tm-cycle-1",
        edition_id="2025",
    )
    outcomes = sections.extract_attendance_observations(
        make_captures(t1, t2),
        scope,
        start_url=start_url,
        competition_id="GB1",
        edition_id="2025",
        extracted_at=extracted,
        universe_version="u-v1",
    )
    outcome = outcomes[0]
    plan = core.plan_for_outcome(
        outcome,
        captured_at=t2,
        scope_values={"competition_id": "GB1", "edition_id": "2025"},
    )

    receipt = write_core_bundle_pyiceberg(
        py_writer,
        [plan],
        run_id=outcome.run_id,
        universe_version="u-v1",
        committed_at=extracted,
    )
    assert receipt["verified"] is True
    assert receipt["receipt_readback"] is True

    bronze_tbl = py_writer.scan_table(
        BRONZE_DB,
        "transfermarkt_attendance_observations",
        row_filter={"competition_id": "GB1", "edition_id": "2025"},
    )
    assert bronze_tbl.num_rows == len(outcome.rows) > 0
    snap_first = py_writer.load_table(
        BRONZE_DB, "transfermarkt_attendance_observations"
    ).current_snapshot().snapshot_id

    # Verify ops.transfermarkt_core_pages_v1 layout for coverage_report.py
    pages_tbl = py_writer.scan_table(OPS_DB, CORE_PAGES_TABLE_NAME)
    assert pages_tbl.num_rows == 2
    assert set(pages_tbl["scope_values_json"].to_pylist()) == {
        '[["competition_id","GB1"],["edition_id","2025"]]'
    }

    # Idempotent repeat of exact same plan must not create a new Bronze snapshot
    receipt_repeat = write_core_bundle_pyiceberg(
        py_writer,
        [plan],
        run_id=outcome.run_id,
        universe_version="u-v1",
        committed_at=extracted,
    )
    assert receipt_repeat["verified"] is True
    snap_second = py_writer.load_table(
        BRONZE_DB, "transfermarkt_attendance_observations"
    ).current_snapshot().snapshot_id
    assert snap_second == snap_first

    # Older capture clock must be rejected with StaleTransfermarktWrite
    older_outcomes = sections.extract_attendance_observations(
        make_captures("2026-11-19T10:00:00.000000+00:00", "2026-11-19T10:05:00.000000+00:00"),
        scope,
        start_url=start_url,
        competition_id="GB1",
        edition_id="2025",
        extracted_at="2026-11-19T10:10:00.000000+00:00",
        universe_version="u-v1",
    )
    older_plan = core.plan_for_outcome(
        older_outcomes[0],
        captured_at="2026-11-19T10:05:00.000000+00:00",
        scope_values={"competition_id": "GB1", "edition_id": "2025"},
    )
    with pytest.raises(StaleTransfermarktWrite):
        write_core_bundle_pyiceberg(
            py_writer,
            [older_plan],
            run_id=older_outcomes[0].run_id,
            universe_version="u-v1",
            committed_at="2026-11-19T10:10:00.000000+00:00",
        )

    # Authoritative empty replacement on a fresher clock clears the scope cleanly
    empty_bytes = (FIXTURES / "attendance" / "empty.html").read_bytes()
    t3 = "2026-11-21T12:00:00.000000+00:00"
    t3_ext = "2026-11-21T12:05:00.000000+00:00"
    empty_cap = SourceCapture(
        url=start_url,
        endpoint="attendance",
        body=empty_bytes,
        capture_id=hashlib.sha256(b"empty-gb1-2025").hexdigest(),
        body_hash=hashlib.sha256(empty_bytes).hexdigest(),
        captured_at=t3,
    )
    empty_out = core.LaneOutcome(
        "attendance_observations",
        "observed_empty",
        "attendance:empty_edition",
        (),
        capture=empty_cap,
        scope=scope,
        extracted_at=t3_ext,
        run_id=core._run_id(scope, t3_ext),
        universe_version="u-v1",
        proof="attendance:empty_edition:GB1:2025",
        pages=((start_url, empty_cap.capture_id, t3, empty_cap.body_hash, ""),),
    )
    empty_plan = core.plan_for_outcome(
        empty_out,
        captured_at=t3,
        scope_values={"competition_id": "GB1", "edition_id": "2025"},
    )
    empty_receipt = write_core_bundle_pyiceberg(
        py_writer,
        [empty_plan],
        run_id=empty_out.run_id,
        universe_version="u-v1",
        committed_at=t3_ext,
    )
    assert empty_receipt["verified"] is True
    assert (
        py_writer.scan_table(
            BRONZE_DB,
            "transfermarkt_attendance_observations",
            row_filter={"competition_id": "GB1", "edition_id": "2025"},
        ).num_rows
        == 0
    )


def test_run_transfermarkt_core_cli_offline_write_and_idempotent_rerun_zero_trino(
    tmp_path, monkeypatch
):
    py_writer = _make_pyiceberg_writer(tmp_path, "core_cli")
    tm_writer = TransfermarktIcebergWriter(pyiceberg_writer=py_writer)
    monkeypatch.setattr(core_cli, "_write_options", lambda _args: {"writer": tm_writer})

    # Package real stage_a_rewrite captures: squad + market_value_points + transfer_events + coach_profile
    squad_meta, squad_body = _load_stage_a_capture(
        "squad", "371a65a4d39aa5e03132455f3a215cfab0e3275238b1dfca075814977e308c48"
    )
    mv_meta, mv_body = _load_stage_a_capture(
        "market_value_points", "76099cdddae1c43066d1930ee5c23b1abcce1a19a88c4ef083d08499637bd4a0"
    )
    tr_meta, tr_body = _load_stage_a_capture(
        "transfer_events", "21be69dc9945984a9536f58ca76ccb6a38ae03022fc7fccaffe0e5f648a645b3"
    )
    cp_meta, cp_body = _load_stage_a_capture(
        "coach_profile", "1821a6f3d1b106773f85623dc6be74dd1274f5dfbed2629f455dfa6a680795db"
    )

    pkg_dir = tmp_path / "fixture_pkg"
    shared_scope = "tm-scope-isr1-2026"
    shared_cycle = "tm-cycle-isr1-2026"
    _write_offline_fixture_package(
        pkg_dir,
        [
            ({**squad_meta, "scope_id": shared_scope, "cycle_id": shared_cycle}, squad_body),
            ({**mv_meta, "scope_id": shared_scope, "cycle_id": shared_cycle}, mv_body),
            ({**tr_meta, "scope_id": shared_scope, "cycle_id": shared_cycle}, tr_body),
            ({**cp_meta, "scope_id": shared_scope, "cycle_id": shared_cycle}, cp_body),
        ],
    )

    report1_path = tmp_path / "report1.json"
    argv = [
        "offline",
        "--fixtures-root",
        str(pkg_dir),
        "--league",
        "ISR1",
        "--season",
        "2627",
        "--write",
        "--require-complete",
        "--report-out",
        str(report1_path),
    ]
    assert core_cli.main(argv) == 0
    rep1 = json.loads(report1_path.read_text(encoding="utf-8"))
    assert rep1["completion"] == {"passed": True, "error": None}
    assert rep1["dq"]["passed"] is True

    tables_checked = (
        "transfermarkt_squad_memberships",
        "transfermarkt_player_attribute_observations",
        "transfermarkt_player_contract_observations",
        "transfermarkt_market_value_points",
        "transfermarkt_transfer_events",
        "transfermarkt_coach_profiles",
    )
    counts_after_run1 = {
        tbl: py_writer.scan_table(BRONZE_DB, tbl).num_rows for tbl in tables_checked
    }
    snaps_after_run1 = {
        tbl: py_writer.load_table(BRONZE_DB, tbl).current_snapshot().snapshot_id
        for tbl in tables_checked
    }
    assert all(count > 0 for count in counts_after_run1.values())

    # Second run (even with auto-sampled fresh extracted_at) skips all Bronze mutations idempotently
    report2_path = tmp_path / "report2.json"
    argv2 = [*argv[:-1], str(report2_path)]
    assert core_cli.main(argv2) == 0
    rep2 = json.loads(report2_path.read_text(encoding="utf-8"))
    assert rep2["completion"] == {"passed": True, "error": None}

    counts_after_run2 = {
        tbl: py_writer.scan_table(BRONZE_DB, tbl).num_rows for tbl in tables_checked
    }
    snaps_after_run2 = {
        tbl: py_writer.load_table(BRONZE_DB, tbl).current_snapshot().snapshot_id
        for tbl in tables_checked
    }
    assert counts_after_run2 == counts_after_run1
    assert snaps_after_run2 == snaps_after_run1


def _load_discovery_module():
    name = "run_transfermarkt_discovery_pyiceberg_test"
    spec = importlib.util.spec_from_file_location(name, DISCOVERY_SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_discovery_write_snapshot_and_read_previous_registry_on_sql_catalog(tmp_path):
    mod = _load_discovery_module()
    py_writer = _make_pyiceberg_writer(tmp_path, "discovery")
    now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
    snap_id = "tm-discovery-" + "a" * 24

    evidence = (
        ClassificationEvidence(
            source_field="catalog_section",
            source_value="National leagues | Men",
            source_url="https://www.transfermarkt.com/wettbewerbe/europa",
            origin=EvidenceOrigin.STRUCTURED,
            competition_type=CompetitionType.DOMESTIC_LEAGUE,
            gender=Gender.MEN,
            team_type=TeamType.CLUB,
            age_category=AgeCategory.SENIOR,
        ),
        ClassificationEvidence(
            source_field="edition_selector",
            source_value="2026/27",
            source_url="https://www.transfermarkt.com/premier-league/startseite/wettbewerb/GB1",
            origin=EvidenceOrigin.STRUCTURED,
            season_format=SeasonFormat.SPLIT_YEAR,
        ),
    )
    comp = CompetitionRecord(
        competition_id="GB1",
        slug="premier-league",
        name="Premier League",
        country="England",
        confederation="UEFA",
        competition_type=CompetitionType.DOMESTIC_LEAGUE,
        gender=Gender.MEN,
        team_type=TeamType.CLUB,
        age_category=AgeCategory.SENIOR,
        season_format=SeasonFormat.SPLIT_YEAR,
        active=True,
        source_url="https://www.transfermarkt.com/premier-league/startseite/wettbewerb/GB1",
        discovered_at=now,
        evidence=evidence,
        registry_snapshot_id=snap_id,
        source_body_hash="1" * 64,
    )
    edition = EditionRecord(
        competition_id="GB1",
        edition_id="2026",
        edition_label="2026/27",
        canonical_season="2627",
        season_format=SeasonFormat.SPLIT_YEAR,
        start_date="2026-08-01",
        end_date="2027-05-31",
        active=True,
        current=True,
        participant_count=20,
        participant_hash="2" * 64,
        source_url="https://www.transfermarkt.com/GB1/saison_id/2026",
        discovered_at=now,
        registry_snapshot_id=snap_id,
        source_body_hash="2" * 64,
    )
    page = RegistryPage(
        snapshot_id=snap_id,
        page_number=1,
        page_count=1,
        source_url="https://www.transfermarkt.com/wettbewerbe/europa",
        source_body_hash="3" * 64,
        competitions=(comp,),
        editions=(edition,),
    )
    from scrapers.transfermarkt.registry import reconcile_registry_pages

    snapshot = reconcile_registry_pages((page,))
    comp_rows, ed_rows, _scopes = mod._flatten_snapshot(
        snapshot,
        cycle_id="tm-registry-cycle-1",
        fetched_at=now,
    )

    # Missing registry state tables return (None, 0, None) / None cleanly
    assert mod.read_registry_facts(py_writer) == (None, 0, None)
    assert mod.read_previous_registry(py_writer, None) is None
    with pytest.raises(mod.DiscoveryRunnerError, match="drifted"):
        mod.read_previous_registry(py_writer, snap_id)

    # Write Bronze discovery tables via PyIcebergBronzeWriter
    outputs = mod._write_snapshot(py_writer, comp_rows, ed_rows, snap_id)
    assert outputs == (
        {"table": "iceberg.bronze.transfermarkt_competitions", "rows": 1},
        {"table": "iceberg.bronze.transfermarkt_competition_editions", "rows": 1},
    )
    comp_snap_1 = py_writer.load_table(
        BRONZE_DB, DISCOVERY_COMPETITIONS_TABLE_NAME
    ).current_snapshot().snapshot_id

    # Idempotent rerun does not advance snapshot
    mod._write_snapshot(py_writer, comp_rows, ed_rows, snap_id)
    comp_snap_2 = py_writer.load_table(
        BRONZE_DB, DISCOVERY_COMPETITIONS_TABLE_NAME
    ).current_snapshot().snapshot_id
    assert comp_snap_2 == comp_snap_1

    # Seed Silver + ops.transfermarkt_registry_state_v2 in SqlCatalog and test read_previous_registry
    state_schema = pa.schema(
        [
            pa.field("state_key", pa.string()),
            pa.field("registry_snapshot_id", pa.string()),
            pa.field("status", pa.string()),
        ]
    )
    py_writer.ensure_table(OPS_DB, "transfermarkt_registry_state_v2", state_schema)
    py_writer.commit_batch(
        [{"state_key": "canonical", "registry_snapshot_id": snap_id, "status": "promoted"}],
        WriteSpec(
            database=OPS_DB,
            table="transfermarkt_registry_state_v2",
            mode="replace_scope",
            natural_key=("state_key",),
            scope_filter={"state_key": "canonical"},
            source="transfermarkt",
        ),
    )

    silver_comp_schema = pa.schema(
        [
            pa.field(col, pa.bool_() if col == "active" else (pa.timestamp("us", tz="UTC") if col == "discovered_at" else pa.string()))
            for col in mod._PREVIOUS_COMPETITION_COLUMNS
        ]
        + [pa.field("registry_snapshot_id", pa.string())]
    )
    silver_ed_schema = pa.schema(
        [
            pa.field(
                col,
                pa.bool_()
                if col in {"active", "is_current"}
                else (
                    pa.int64()
                    if col == "participant_count"
                    else (
                        pa.date32()
                        if col in {"start_date", "end_date"}
                        else (pa.timestamp("us", tz="UTC") if col == "discovered_at" else pa.string())
                    )
                ),
            )
            for col in mod._PREVIOUS_EDITION_COLUMNS
        ]
        + [pa.field("registry_snapshot_id", pa.string())]
    )
    py_writer.ensure_table(SILVER_DB, "transfermarkt_competitions_v2", silver_comp_schema)
    py_writer.ensure_table(SILVER_DB, "transfermarkt_competition_editions_v2", silver_ed_schema)

    s_comp_row = {col: comp_rows[0][col] for col in mod._PREVIOUS_COMPETITION_COLUMNS}
    s_comp_row["registry_snapshot_id"] = snap_id
    s_ed_row = {
        col: (ed_rows[0]["current"] if col == "is_current" else ed_rows[0][col])
        for col in mod._PREVIOUS_EDITION_COLUMNS
    }
    s_ed_row["registry_snapshot_id"] = snap_id

    py_writer.commit_batch(
        [s_comp_row],
        WriteSpec(
            database=SILVER_DB,
            table="transfermarkt_competitions_v2",
            mode="replace_scope",
            natural_key=("registry_snapshot_id", "competition_id"),
            scope_filter={"registry_snapshot_id": snap_id},
            source="transfermarkt",
        ),
    )
    py_writer.commit_batch(
        [s_ed_row],
        WriteSpec(
            database=SILVER_DB,
            table="transfermarkt_competition_editions_v2",
            mode="replace_scope",
            natural_key=("registry_snapshot_id", "competition_id", "edition_id"),
            scope_filter={"registry_snapshot_id": snap_id},
            source="transfermarkt",
        ),
    )

    facts_id, facts_count, facts_last = mod.read_registry_facts(py_writer)
    assert (facts_id, facts_count, facts_last) == (snap_id, 1, now)
    prev = mod.read_previous_registry(py_writer, snap_id)
    assert prev is not None
    assert prev.snapshot_id == snap_id
    assert set(prev.competitions) == {"GB1"}
    assert prev.current_edition("GB1") == "2026"

    with pytest.raises(mod.DiscoveryRunnerError, match="drifted"):
        mod.read_previous_registry(py_writer, "tm-discovery-" + "b" * 24)


def test_guard_frames_and_guard_cached_frames_and_write_dataframe_on_sql_catalog(tmp_path):
    from dags.scripts import run_transfermarkt_scraper as run
    from scrapers.transfermarkt import scraper as tm

    py_writer = _make_pyiceberg_writer(tmp_path, "guards")
    tm_writer = TransfermarktIcebergWriter(pyiceberg_writer=py_writer)
    fake_scraper = SimpleNamespace(_iceberg_writer=tm_writer)

    t_new = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
    t_old = t_new - timedelta(hours=2)

    df_new = tm._with_metadata(
        [
            {
                "player_id": "99",
                "mv_date": date(2026, 6, 1),
                "value_eur": 5_000_000,
                "fetched_at": t_new.isoformat(),
                "parser_revision": tm.PARSER_REVISION,
                "schema_revision": tm.SCHEMA_REVISION,
            }
        ],
        tm.MARKET_VALUE_POINT_COLUMNS,
        entity_type="market_value_points",
        batch_id="batch-new",
    )
    tm_writer.write_dataframe(
        df_new,
        database=BRONZE_DB,
        table="transfermarkt_market_value_points",
        delete_filter="player_id = '99'",
    )

    outputs = run.ENTITY_SPECS[run.ENTITY_MV_HISTORY].outputs
    df_stale = df_new.copy()
    df_stale["fetched_at"] = pd.to_datetime([t_old], utc=True)
    with pytest.raises(StaleTransfermarktWrite, match="newer capture already committed"):
        guard_frames(
            fake_scraper,
            outputs,
            {"market_value_points": df_stale, "legacy_market_value_history": df_stale},
        )

    # Fresh clock passes guard_frames
    df_fresher = df_new.copy()
    df_fresher["fetched_at"] = pd.to_datetime([t_new + timedelta(minutes=5)], utc=True)
    guard_frames(
        fake_scraper,
        outputs,
        {"market_value_points": df_fresher, "legacy_market_value_history": df_fresher},
    )

    # guard_cached_frames verifies matching batch and rejects altered payload
    cached = df_new.copy()
    cached.attrs["tm_original_capture_refs"] = [{"player_id": "99", "batch_id": "batch-new"}]
    guard_cached_frames(fake_scraper, outputs, {"market_value_points": cached})

    drifted = cached.copy()
    drifted["value_eur"] = 999
    drifted.attrs["tm_original_capture_refs"] = [{"player_id": "99", "batch_id": "batch-new"}]
    with pytest.raises(StaleTransfermarktWrite, match="cached career physical captures changed"):
        guard_cached_frames(fake_scraper, outputs, {"market_value_points": drifted})


def test_stale_merge_and_equal_clock_conflict_and_missing_table_classifier(tmp_path):
    from scrapers.transfermarkt.writer import (
        is_missing_iceberg_table_error,
        write_core_bundle_pyiceberg,
    )

    assert is_missing_iceberg_table_error(RuntimeError("NoSuchTableError: bronze.foo"))
    assert is_missing_iceberg_table_error(RuntimeError("Table does not exist: bronze.foo"))
    assert not is_missing_iceberg_table_error(ValueError("Column 'foo' does not exist"))

    writer = _make_pyiceberg_writer(tmp_path, "stale_merge")
    mv_meta, mv_body = _load_stage_a_capture(
        "market_value_points",
        "76099cdddae1c43066d1930ee5c23b1abcce1a19a88c4ef083d08499637bd4a0",
    )

    def _mv_plan(clock: str, cap_id: str, extra: bytes = b""):
        raw = mv_body + extra
        hex_cap_id = hashlib.sha256(cap_id.encode()).hexdigest()
        player_id = mv_meta["url"].rstrip("/").rsplit("/", 1)[-1]
        cap = SourceCapture(
            url=mv_meta["url"],
            endpoint="market_value_points",
            body=raw,
            capture_id=hex_cap_id,
            body_hash=hashlib.sha256(raw).hexdigest(),
            captured_at=clock,
        )
        scope = ScopeContext(
            league="ISR1",
            season="2627",
            scope_id="isr1-mv",
            cycle_id="cycle-mv",
            player_id=player_id,
            edition_id="2026",
        )
        out = core.extract_career_observations(
            cap,
            scope,
            extracted_at=clock,
            universe_version="u1",
        )
        return core.plan_for_outcome(
            out,
            captured_at=clock,
            scope_values={"player_id": player_id},
        ), out.run_id

    fresh_plan, fresh_run = _mv_plan("2026-12-19T10:00:00.000000+00:00", "cap-fresh")
    write_core_bundle_pyiceberg(
        writer,
        [fresh_plan],
        run_id=fresh_run,
        universe_version="u1",
        committed_at="2026-12-19T10:00:00.000000+00:00",
    )

    stale_merge, stale_run = _mv_plan("2026-12-19T09:00:00.000000+00:00", "cap-stale")
    with pytest.raises(StaleTransfermarktWrite):
        write_core_bundle_pyiceberg(
            writer,
            [stale_merge],
            run_id=stale_run,
            universe_version="u1",
            committed_at="2026-12-19T09:00:00.000000+00:00",
        )

    conflict_equal_clock, conflict_run = _mv_plan(
        "2026-12-19T10:00:00.000000+00:00",
        "cap-conflict",
        extra=b"\n",
    )
    with pytest.raises(StaleTransfermarktWrite, match="conflicting equal-clock"):
        write_core_bundle_pyiceberg(
            writer,
            [conflict_equal_clock],
            run_id=conflict_run,
            universe_version="u1",
            committed_at="2026-12-19T10:00:00.000000+00:00",
        )


def test_scraper_compat_deadline_schema_evolution_batch_id_and_timestamp_types(tmp_path):
    from types import SimpleNamespace
    from pyiceberg.types import TimestampType
    from dags.utils import transfermarkt_current_write as cw
    from scrapers.base.base_scraper import BaseScraper, ReplaceGuardError
    from scrapers.transfermarkt.writer import (
        TransfermarktIcebergWriter,
        discovery_competitions_arrow_schema,
        discovery_editions_arrow_schema,
        ensure_discovery_tables,
    )

    py_writer = _make_pyiceberg_writer(tmp_path, "scraper_compat")
    tm_writer = TransfermarktIcebergWriter(pyiceberg_writer=py_writer)

    # 1. Discovery Bronze schemas must use naive UTC TimestampType (timestamp(6)), not TimestamptzType
    assert discovery_competitions_arrow_schema().field("discovered_at").type.tz is None
    assert discovery_editions_arrow_schema().field("fetched_at").type.tz is None
    ensure_discovery_tables(py_writer)
    comp_ice_schema = py_writer.load_table(BRONZE_DB, "transfermarkt_competitions").schema()
    for ts_col in ("discovered_at", "fetched_at", "_ingested_at"):
        assert isinstance(comp_ice_schema.find_field(ts_col).field_type, TimestampType)

    # 2. _current_writer_deadline works on TransfermarktIcebergWriter and enforces 30s budget
    clock_now = [100.0]
    dummy_scraper = SimpleNamespace(
        _iceberg_writer=tm_writer,
        _current_deadline_monotonic=120.0,  # 20s left <= 30s -> must refuse write
        _current_clock=lambda: clock_now[0],
        _http_client=SimpleNamespace(),
    )
    df_init = pd.DataFrame(
        {
            "competition_id": ["GB1", "GB1", "GB1", "GB1"],
            "edition_id": ["2025", "2025", "2025", "2025"],
            "player_id": ["1", "2", "3", "4"],
            "fetched_at": pd.to_datetime(["2026-12-19T10:00:00Z"] * 4, utc=True),
            "_batch_id": ["batch-1"] * 4,
        }
    )
    with cw._current_writer_deadline(dummy_scraper):
        with pytest.raises(cw.CurrentWriteError, match="prohibits another writer"):
            tm_writer.write_dataframe(df_init, database=BRONZE_DB, table="custom_roster")

    dummy_scraper._current_deadline_monotonic = 200.0  # 100s left -> succeeds
    with cw._current_writer_deadline(dummy_scraper):
        tm_writer.write_dataframe(df_init, database=BRONZE_DB, table="custom_roster")

    # Verify timestamp column landed as naive TimestampType, not TimestamptzType
    roster_schema = py_writer.load_table(BRONZE_DB, "custom_roster").schema()
    assert isinstance(roster_schema.find_field("fetched_at").field_type, TimestampType)

    # 3. _batch_id update on unchanged business payload + schema evolution adding a new nullable column
    df_rebatch = df_init.copy()
    df_rebatch["_batch_id"] = "batch-2"
    df_rebatch["new_context_col"] = [None, "loan", None, None]
    tm_writer.write_dataframe(
        df_rebatch,
        database=BRONZE_DB,
        table="custom_roster",
        delete_filter="competition_id = 'GB1' AND edition_id = '2025'",
    )
    persisted = py_writer.scan_table(BRONZE_DB, "custom_roster").to_pylist()
    assert {r["_batch_id"] for r in persisted} == {"batch-2"}
    assert {r["new_context_col"] for r in persisted} == {None, "loan"}

    # 4. Unmatched delete_filter rows or unscoped mode='overwrite' must fail closed (never wipe scope)
    with pytest.raises(ValueError, match="unscoped full-table overwrite"):
        tm_writer.write_dataframe(
            df_rebatch, database=BRONZE_DB, table="custom_roster", mode="overwrite"
        )
    with pytest.raises(ValueError, match="matched 0 rows"):
        tm_writer.write_dataframe(
            df_rebatch,
            database=BRONZE_DB,
            table="custom_roster",
            delete_filter="competition_id = 'ES1' AND edition_id = '2025'",
        )
    assert py_writer.scan_table(BRONZE_DB, "custom_roster").num_rows == 4

    # 5. BaseScraper._enforce_replace_guard works Zero-Trino via table_exists + _get_trino_manager()
    class _DummyTMScraper(BaseScraper):
        SOURCE_NAME = "transfermarkt"

        def __init__(self):
            self._iceberg_writer = tm_writer
            self._stats = {"tables_written": []}

        def scrape_all(self):
            return {}

    s = _DummyTMScraper()
    df_shrunk = df_rebatch.iloc[:1].copy()  # 1 player vs 4 existing -> 0.25 < 0.8
    with pytest.raises(ReplaceGuardError, match="distinct player_id"):
        s.save_to_iceberg(
            df_shrunk,
            "custom_roster",
            database=BRONZE_DB,
            replace_partitions=["competition_id", "edition_id"],
            min_replace_ratio=0.8,
            replace_guard_key="player_id",
        )


def test_multiscope_single_capture_replay_and_historical_observation_clock_merge(tmp_path):
    from scrapers.transfermarkt import injury_sections, native_writer
    from scrapers.transfermarkt.writer import build_pages_rows, write_core_bundle_pyiceberg

    py_writer = _make_pyiceberg_writer(tmp_path, "multiscope_and_hist")

    # 1. Two scopes sharing one source_capture_id with different row counts must replay idempotently
    from dataclasses import replace as dc_replace

    shared_cap = hashlib.sha256(b"shared-multi-scope-capture").hexdigest()
    clock = "2026-12-19T10:00:00.000000+00:00"
    rep_body = json.dumps(
        {
            "success": True,
            "data": [
                {
                    "id": "101",
                    "attributes": {"consultantAgencyId": 55},
                    "clubAssignments": [{"clubId": 11, "type": "current"}],
                },
                {
                    "id": "102",
                    "attributes": {"consultantAgencyId": 77},
                    "clubAssignments": [{"clubId": 11, "type": "current"}],
                },
            ],
        }
    ).encode("utf-8")
    rep_capture = SourceCapture(
        url="https://tmapi.transfermarkt.technology/players?ids[]=101&ids[]=102",
        endpoint="representation",
        body=rep_body,
        capture_id=shared_cap,
        body_hash=hashlib.sha256(rep_body).hexdigest(),
        captured_at=clock,
    )
    rep_scope = ScopeContext(
        league="GB1",
        season="2526",
        scope_id="gb1-rep",
        cycle_id="cycle-rep",
        edition_id="2025",
    )
    rep_outcomes = sections.extract_representation_observations(
        rep_capture,
        rep_scope,
        expected_ids=("101", "102"),
        extracted_at=clock,
        universe_version="u1",
    )
    out2_empty = dc_replace(
        rep_outcomes[1],
        status="observed_empty",
        status_reason="representation:empty",
        rows=(),
        proof="representation:empty:102",
    )
    p1 = core.plan_for_outcome(
        rep_outcomes[0], captured_at=clock, scope_values={"player_id": "101"}
    )
    p2 = core.plan_for_outcome(
        out2_empty, captured_at=clock, scope_values={"player_id": "102"}
    )
    run_id = rep_outcomes[0].run_id
    assert len(p1.rows) != len(p2.rows)

    write_core_bundle_pyiceberg(
        py_writer, [p1, p2], run_id=run_id, universe_version="u1", committed_at=clock
    )
    # Replaying the exact multi-scope packet must succeed without expected_rows cross-scope collision
    rep = write_core_bundle_pyiceberg(
        py_writer, [p1, p2], run_id=run_id, universe_version="u1", committed_at=clock
    )
    assert rep["verified"] is True

    # 2. Out-of-order historical replay on an _OBSERVATION_CLOCK_ENTITIES table must succeed
    inj_raw = safe_gzip_decompress(
        (FIXTURES / "injury_sections" / "player_28003_injury.json.gz").read_bytes()
    )

    def _inj_plan(obs_clock: str, tag: str):
        cap = SourceCapture(
            url="https://tmapi.transfermarkt.technology/player/28003/injury",
            endpoint="player_injury_history",
            body=inj_raw,
            capture_id=hashlib.sha256(tag.encode()).hexdigest(),
            body_hash=hashlib.sha256(inj_raw).hexdigest(),
            captured_at=obs_clock,
        )
        sc = ScopeContext(
            league="MLS1",
            season="2627",
            scope_id="mls-28003",
            cycle_id=f"cycle-{tag}",
            player_id="28003",
            edition_id="2026",
        )
        out = injury_sections.extract(
            (cap,), sc, extracted_at=obs_clock, universe_version="u1"
        )[0]
        return (
            core.plan_for_outcome(
                out, captured_at=obs_clock, scope_values={"player_id": "28003"}
            ),
            out.run_id,
        )

    newer_inj, newer_run = _inj_plan("2026-12-19T12:00:00.000000+00:00", "newer-inj")
    older_inj, older_run = _inj_plan("2026-12-18T12:00:00.000000+00:00", "older-inj")
    write_core_bundle_pyiceberg(
        py_writer,
        [newer_inj],
        run_id=newer_run,
        universe_version="u1",
        committed_at="2026-12-19T12:00:00.000000+00:00",
    )
    # Historical observation-clock capture must accumulate via upsert_scope without StaleTransfermarktWrite
    hist_ack = write_core_bundle_pyiceberg(
        py_writer,
        [older_inj],
        run_id=older_run,
        universe_version="u1",
        committed_at="2026-12-18T12:00:00.000000+00:00",
    )
    assert hist_ack["verified"] is True

    # 3. build_pages_rows rows_sha256 matches native_writer._page_digest(..., 8)
    att_p1 = (FIXTURES / "attendance" / "page_1.html").read_bytes()
    att_p2 = (FIXTURES / "attendance" / "page_2.html").read_bytes()
    att_url = "https://www.transfermarkt.com/premier-league/besucherzahlen/wettbewerb/GB1/saison_id/2025"
    att_cap1 = SourceCapture(
        url=att_url,
        endpoint="attendance",
        body=att_p1,
        capture_id=hashlib.sha256(b"att-1").hexdigest(),
        body_hash=hashlib.sha256(att_p1).hexdigest(),
        captured_at=clock,
    )
    att_cap2 = SourceCapture(
        url=att_url + "?page=2",
        endpoint="attendance",
        body=att_p2,
        capture_id=hashlib.sha256(b"att-2").hexdigest(),
        body_hash=hashlib.sha256(att_p2).hexdigest(),
        captured_at=clock,
    )
    att_out = sections.extract_attendance_observations(
        (att_cap1, att_cap2),
        ScopeContext(
            league="GB1",
            season="2526",
            scope_id="gb1-att",
            cycle_id="c-att",
            edition_id="2025",
        ),
        start_url=att_url,
        competition_id="GB1",
        edition_id="2025",
        extracted_at=clock,
        universe_version="u1",
    )[0]
    att_plan = core.plan_for_outcome(
        att_out,
        captured_at=clock,
        scope_values={"competition_id": "GB1", "edition_id": "2025"},
    )
    p1_rows = [dict(r) for r in att_plan.rows if r["source_capture_id"] == att_cap1.capture_id]
    prow = build_pages_rows(att_plan, receipt_id="rid-1", acknowledged_at=clock)[0]
    assert prow["rows_sha256"] == native_writer._page_digest(
        att_plan, att_plan.pages[0], p1_rows, 8
    )
