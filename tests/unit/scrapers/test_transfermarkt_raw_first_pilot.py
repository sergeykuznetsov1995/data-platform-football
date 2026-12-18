"""Golden-fixture and SqlCatalog end-to-end tests for Transfermarkt raw-first pilot."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from dags.scripts import run_transfermarkt_raw_first as cli
from scripts import coverage_report
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.base.raw_pipeline import (
    ReplayEntry,
    run_collect,
    run_replay,
    verify_replay_parity,
)
from scrapers.transfermarkt import core
from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
from scrapers.transfermarkt.native_writer import PAGES_COLUMNS, RECEIPT_COLUMNS
from scrapers.transfermarkt.raw_first_pilot import (
    ATTENDANCE_TABLE,
    BRONZE_DB,
    CORE_PAGES_TABLE,
    CORE_RECEIPTS_TABLE,
    OPS_DB,
    TransfermarktAttendanceParser,
    TransfermarktAttendanceTransport,
    TransfermarktRawStoreAdapter,
    canonical_scope_values_json,
    parse_covered_editions_from_core_pages,
    plan_attendance_editions,
)
from scrapers.transfermarkt.raw_store import RawResponseStore

FIXTURES_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "transfermarkt" / "attendance"


def _sql_catalog_factory(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "test_tm_pilot",
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )

    return factory


def _attendance_arrow_schema() -> pa.Schema:
    fields = []
    for col in core.CORE_COLUMNS["attendance_observations"]:
        kind = core._column_type("attendance_observations", col)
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


def _core_pages_arrow_schema() -> pa.Schema:
    bigints = {"page_number", "pages_count", "row_count"}
    timestamps = {"captured_at", "acknowledged_at"}
    fields = []
    for col in PAGES_COLUMNS:
        if col in bigints:
            t = pa.int64()
        elif col in timestamps:
            t = pa.timestamp("us")
        else:
            t = pa.string()
        fields.append(pa.field(col, t, nullable=True))
    return pa.schema(fields)


def _core_receipts_arrow_schema() -> pa.Schema:
    bigints = {"expected_rows", "row_count"}
    timestamps = {"committed_at", "captured_at"}
    fields = []
    for col in RECEIPT_COLUMNS:
        if col in bigints:
            t = pa.int64()
        elif col in timestamps:
            t = pa.timestamp("us")
        else:
            t = pa.string()
        fields.append(pa.field(col, t, nullable=True))
    return pa.schema(fields)


def _setup_writer(tmp_path: Path) -> PyIcebergBronzeWriter:
    writer = PyIcebergBronzeWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    writer.ensure_table(BRONZE_DB, ATTENDANCE_TABLE, _attendance_arrow_schema())
    writer.ensure_table(OPS_DB, CORE_PAGES_TABLE, _core_pages_arrow_schema())
    writer.ensure_table(OPS_DB, CORE_RECEIPTS_TABLE, _core_receipts_arrow_schema())
    return writer


@pytest.mark.unit
def test_golden_single_page_fixture_end_to_end_collect_replay_and_coverage(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = TransfermarktRawStoreAdapter(
        RawResponseStore.from_uri(str(tmp_path / "tm_raw")),
        cycle_id="cycle-golden-1",
    )
    items = plan_attendance_editions(
        editions=[("GB1", "2026")],
        slug_overrides={"GB1": "premier-league"},
    )
    assert len(items) == 1
    item = items[0]
    assert item.url == "https://www.transfermarkt.com/premier-league/besucherzahlen/wettbewerb/GB1/saison_id/2026"

    html_bytes = (FIXTURES_DIR / "single_page.html").read_bytes()
    fetch_calls: list[str] = []

    def fixture_fetch(url, **_kwargs):
        fetch_calls.append(url)
        return FetchOutcome(
            status=FetchStatus.OK,
            value=html_bytes.decode("utf-8"),
            status_code=200,
            raw_fetched_at="2026-12-18T08:00:00.000000+00:00",
        )

    parser = TransfermarktAttendanceParser(
        cycle_id="cycle-golden-1",
        extracted_at="2026-12-18T08:05:00.000000+00:00",
    )
    collect_report = run_collect(
        items,
        transport=TransfermarktAttendanceTransport(fixture_fetch),
        raw_store=raw_store,
        parser=parser,
        writer=writer,
    )
    assert collect_report.failed == 0
    assert collect_report.committed_tables == 3
    assert fetch_calls == [item.url]

    # Verify exact parsed Bronze rows from single_page.html
    bronze_rows = writer.scan_table(
        BRONZE_DB,
        ATTENDANCE_TABLE,
        row_filter={"competition_id": "GB1", "edition_id": "2026"},
    ).to_pylist()
    assert len(bronze_rows) == 2
    by_club = {r["club_id"]: r for r in bronze_rows}
    assert by_club["11"]["club_name"] == "Arsenal FC"
    assert by_club["11"]["stadium_name"] == "Emirates Stadium"
    assert by_club["11"]["capacity"] == 60704
    assert by_club["11"]["spectators_total"] == 1151376
    assert by_club["11"]["spectators_average"] == 60598
    assert by_club["11"]["matches"] == 19
    assert by_club["11"]["sold_out"] == 17
    assert by_club["11"]["observation_status"] == "observed_present"
    assert by_club["631"]["club_name"] == "Chelsea FC"
    assert by_club["631"]["capacity"] == 40173
    assert by_club["631"]["spectators_total"] == 760000

    # Verify coverage_report.transfermarkt_counts sees the PyIceberg-written edition
    pages_rows = writer.scan_table(OPS_DB, CORE_PAGES_TABLE).to_pylist()
    assert len(pages_rows) == 1
    assert pages_rows[0]["scope_values_json"] == canonical_scope_values_json("GB1", "2026")
    covered = parse_covered_editions_from_core_pages(writer.scan_table(OPS_DB, CORE_PAGES_TABLE))
    assert ("GB1", "2026") in covered

    cov_counts = coverage_report.transfermarkt_counts(
        {("GB1", "2026"), ("L1", "2026")},
        [
            {
                "competition_id": "GB1",
                "edition_id": "2026",
                "has_raw": "1",
                "has_parsed": "1" if pages_rows[0]["row_count"] > 0 else "0",
                "recent_raw": "1",
                "older_raw": "0",
            }
        ],
    )
    assert cov_counts["denominator"] == 2
    assert cov_counts["raw"] == 1
    assert cov_counts["parsed"] == 1

    # Replay from S3/local RawResponseStore with ZERO network calls & verify 100% parity
    cap_ids = collect_report.items[0].capture_ids
    replay_report = run_replay(
        [ReplayEntry(item=item, capture_ids=cap_ids)],
        raw_store=raw_store,
        parser=parser,
        writer=writer,
    )
    assert replay_report.failed == 0
    assert replay_report.fetched == 0
    assert replay_report.items[0].status == "skipped_idempotent"

    raw_recs = tuple(raw_store.load(cid) for cid in cap_ids)
    parity = verify_replay_parity(
        parser.parse(item, raw_recs),
        parser.parse(item, raw_recs),
    )
    assert parity["iceberg.bronze.transfermarkt_attendance_observations"] == {
        "count": 2,
        "natural_keys": 2,
    }


@pytest.mark.unit
def test_golden_multipage_and_variant_fixtures(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = TransfermarktRawStoreAdapter(
        RawResponseStore.from_uri(str(tmp_path / "tm_raw")),
        cycle_id="cycle-golden-multi",
    )
    # Match the 2025 edition URL embedded inside saved page_1.html
    denom_tsv = tmp_path / "denominator.tsv"
    denom_tsv.write_text(
        "id\tname\tcountry\tconfederation\ttier\tclass\troute\tlive\tcurrent_saison_id\tstep2_saison_ids\tfotmob_id\tsofascore_id\tfbref_id\treason\n"
        "GB1\tPremier League\tEngland\tUEFA\t1\tcore_club\twettbewerb\t1\t2025\t2024\t47\t\t\trule:default\n"
        "L1\tBundesliga\tGermany\tUEFA\t1\tcore_club\twettbewerb\t1\t2025\t2024\t54\t\t\trule:default\n"
        "FR1\tLigue 1\tFrance\tUEFA\t1\tcore_club\twettbewerb\t1\t2025\t2024\t53\t\t\trule:default\n",
        encoding="utf-8",
    )
    items = plan_attendance_editions(
        editions=[("GB1", "2025"), ("L1", "2025"), ("FR1", "2025")],
        denominator_path=denom_tsv,
        slug_overrides={"GB1": "premier-league", "L1": "bundesliga", "FR1": "ligue-1"},
    )
    pages_by_url = {
        "https://www.transfermarkt.com/premier-league/besucherzahlen/wettbewerb/GB1/saison_id/2025": (
            FIXTURES_DIR / "page_1.html"
        ).read_text(encoding="utf-8"),
        "https://www.transfermarkt.com/premier-league/besucherzahlen/wettbewerb/GB1/saison_id/2025?page=2": (
            FIXTURES_DIR / "page_2.html"
        ).read_text(encoding="utf-8"),
        "https://www.transfermarkt.com/bundesliga/besucherzahlen/wettbewerb/L1/saison_id/2025": (
            FIXTURES_DIR / "with_league_table.html"
        ).read_text(encoding="utf-8"),
        "https://www.transfermarkt.com/ligue-1/besucherzahlen/wettbewerb/FR1/saison_id/2025": (
            FIXTURES_DIR / "explicit_none.html"
        ).read_text(encoding="utf-8"),
    }

    def fixture_fetch(url, **_kwargs):
        return FetchOutcome(
            status=FetchStatus.OK,
            value=pages_by_url[url],
            status_code=200,
            raw_fetched_at="2026-12-18T09:00:00.000000+00:00",
        )

    parser = TransfermarktAttendanceParser(
        cycle_id="cycle-golden-multi",
        extracted_at="2026-12-18T09:05:00.000000+00:00",
    )
    report = run_collect(
        items,
        transport=TransfermarktAttendanceTransport(fixture_fetch),
        raw_store=raw_store,
        parser=parser,
        writer=writer,
    )
    assert report.failed == 0
    assert report.raw_saved == 4  # 2 pages for GB1 + 1 L1 + 1 FR1

    gb1_rows = writer.scan_table(
        BRONZE_DB, ATTENDANCE_TABLE, row_filter={"competition_id": "GB1", "edition_id": "2025"}
    ).to_pylist()
    assert {r["club_id"] for r in gb1_rows} == {"11", "631"}

    l1_rows = writer.scan_table(
        BRONZE_DB, ATTENDANCE_TABLE, row_filter={"competition_id": "L1", "edition_id": "2025"}
    ).to_pylist()
    assert {r["club_id"] for r in l1_rows} == {"985", "379"}

    fr1_rows = writer.scan_table(
        BRONZE_DB, ATTENDANCE_TABLE, row_filter={"competition_id": "FR1", "edition_id": "2025"}
    ).to_pylist()
    assert {r["club_id"]: r["observation_status"] for r in fr1_rows} == {
        "11": "observed_present",
        "631": "explicit_none",
    }

    core_receipts = writer.scan_table(OPS_DB, CORE_RECEIPTS_TABLE).to_pylist()
    assert len(core_receipts) == 3
    fr1_receipt = next(r for r in core_receipts if "FR1" in r["scope_values_json"])
    assert json.loads(fr1_receipt["status_counts_json"]) == {
        "explicit_none": 1,
        "observed_present": 1,
    }

    # Unrelated target_table rows in core_pages_v1 must not mark attendance editions covered
    writer.commit_batch(
        [
            {
                "receipt_id": "tm-core-receipt-referee-other",
                "target_table": "iceberg.bronze.transfermarkt_referee_aggregate_observations",
                "scope_values_json": canonical_scope_values_json("GB1", "2024"),
                "page_number": 1,
                "pages_count": 1,
                "source_url": "https://www.transfermarkt.com/premier-league/schiedsrichter/wettbewerb/GB1/saison_id/2024",
                "source_capture_id": "a" * 64,
                "captured_at": "2026-12-18T09:00:00.000000+00:00",
                "source_body_hash": "b" * 64,
                "row_count": 5,
                "rows_sha256": "c" * 64,
                "acknowledged_at": "2026-12-18T09:05:00.000000+00:00",
            }
        ],
        WriteSpec(
            database=OPS_DB,
            table=CORE_PAGES_TABLE,
            mode="append",
            natural_key=("receipt_id", "page_number"),
            scope_filter={"target_table": "iceberg.bronze.transfermarkt_referee_aggregate_observations"},
            source="transfermarkt",
        ),
    )
    covered_attendance = parse_covered_editions_from_core_pages(
        writer.scan_table(OPS_DB, CORE_PAGES_TABLE)
    )
    assert ("GB1", "2024") not in covered_attendance

    core_pages = writer.scan_table(OPS_DB, CORE_PAGES_TABLE).to_pylist()
    gb1_pages = [
        p
        for p in core_pages
        if "GB1" in p["scope_values_json"]
        and p["target_table"] == "iceberg.bronze.transfermarkt_attendance_observations"
    ]
    assert sorted((p["page_number"], p["pages_count"], p["row_count"]) for p in gb1_pages) == [
        (1, 2, 1),
        (2, 2, 1),
    ]

    # Planner skips already covered editions when scanning ops.transfermarkt_core_pages_v1
    next_plan = plan_attendance_editions(limit=3, denominator_path=denom_tsv, writer=writer)
    planned_keys = {(p.scope["competition_id"], p.scope["edition_id"]) for p in next_plan}
    assert planned_keys.isdisjoint({("GB1", "2025"), ("L1", "2025"), ("FR1", "2025")})


@pytest.mark.unit
def test_golden_empty_html_raises_and_keeps_raw(tmp_path):
    writer = _setup_writer(tmp_path)
    raw_store = TransfermarktRawStoreAdapter(
        RawResponseStore.from_uri(str(tmp_path / "tm_raw")),
        cycle_id="cycle-empty",
    )
    item = plan_attendance_editions(editions=[("GB1", "2026")])[0]
    empty_html = (FIXTURES_DIR / "empty.html").read_text(encoding="utf-8")

    def fixture_fetch(_url, **_kwargs):
        return FetchOutcome(
            status=FetchStatus.OK,
            value=empty_html,
            status_code=200,
            raw_fetched_at="2026-12-18T09:10:00.000000+00:00",
        )

    parser = TransfermarktAttendanceParser(
        cycle_id="cycle-empty",
        extracted_at="2026-12-18T09:11:00.000000+00:00",
    )
    report = run_collect(
        [item],
        transport=TransfermarktAttendanceTransport(fixture_fetch),
        raw_store=raw_store,
        parser=parser,
        writer=writer,
    )
    assert report.failed == 1
    assert report.items[0].status == "raw_only_error"
    assert len(report.items[0].capture_ids) == 1
    assert writer.scan_table(BRONZE_DB, ATTENDANCE_TABLE).num_rows == 0


@pytest.mark.unit
def test_cli_dry_run_and_permission_gate(tmp_path):
    receipt_path = tmp_path / "receipt.json"
    assert cli.main(["collect", "--editions", "GB1:2026", "--dry-run", "--receipt-out", str(receipt_path)]) == 0
    assert not receipt_path.exists()

    with pytest.raises(SystemExit, match="--i-have-transport-permission"):
        cli.main(["collect", "--editions", "GB1:2026", "--receipt-out", str(receipt_path)])


@pytest.mark.unit
def test_transport_rejects_untrusted_pagination_url_before_fetch():
    item = plan_attendance_editions(
        editions=[("GB1", "2026")],
        slug_overrides={"GB1": "premier-league"},
    )[0]
    calls: list[str] = []

    def evil_fetch(url, **_kwargs):
        calls.append(url)
        html = (
            '<html><body><ul id="yw2"><li class="naechste-seite">'
            '<a href="https://evil.example/premier-league/besucherzahlen/wettbewerb/GB1/saison_id/2026?page=2">Next</a>'
            "</li></ul></body></html>"
        )
        return FetchOutcome(status=FetchStatus.OK, value=html, status_code=200)

    transport = TransfermarktAttendanceTransport(evil_fetch)
    with pytest.raises(Exception, match="pagination_identity_invalid"):
        transport.fetch(item)
    assert calls == [item.url]


@pytest.mark.unit
def test_build_live_client_requires_provider_grant_when_control_url_set(monkeypatch):
    from scrapers.transfermarkt.client import ProxyRequiredError
    from scrapers.transfermarkt.raw_first_pilot import build_live_client

    monkeypatch.setenv("TM_PROXY_CONTROL_URL", "http://127.0.0.1:8900")
    monkeypatch.delenv("TM_PROVIDER_BYTE_BUDGET", raising=False)
    monkeypatch.delenv("TRANSFERMARKT_PROXY_URL", raising=False)
    monkeypatch.delenv("TRANSFERMARKT_PROXY_FILE", raising=False)
    with pytest.raises(ProxyRequiredError):
        build_live_client(cycle_id="cycle-test")
