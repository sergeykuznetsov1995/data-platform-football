"""Offline CLI tests for dags/scripts/run_sofifa_v2_scraper.py."""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from dags.scripts import run_sofifa_v2_scraper as cli
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.sofifa_v2 import PLAYER_TABLE, SoFIFATransport, build_write_spec

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "sofifa_v2"


def _sql_writer(tmp_path: Path) -> PyIcebergBronzeWriter:
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"
    return PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "cli_sofifa_v2",
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )
    )


def _transport() -> SoFIFATransport:
    home_bytes = gzip.open(FIXTURES / "fc27_home_270012.html.gz", "rb").read()
    leagues_bytes = (FIXTURES / "leagues_api_270012.json").read_bytes()
    players_bytes = (FIXTURES / "players_showcol_270012.html").read_bytes()

    def http_get(url: str, _timeout: float):
        path = urlsplit(url).path
        if path == "/":
            return 200, home_bytes, {"Content-Type": "text/html"}
        if path == "/api/league":
            return 200, leagues_bytes, {"Content-Type": "application/json"}
        if path == "/players":
            return 200, players_bytes, {"Content-Type": "text/html"}
        return 404, b"not found", {}

    return SoFIFATransport(http_get=http_get, min_interval_s=0.0, jitter_s=0.0, page_step=10)


@pytest.mark.unit
def test_cli_dry_run_writes_receipt_without_network_or_iceberg(tmp_path: Path):
    out = tmp_path / "dry.json"
    code = cli.main(
        ["--action", "collect", "--dry-run", "--run-id", "dry-1", "--output", str(out)]
    )
    assert code == 0
    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["status"] == "dry_run"
    assert payload["planned"] == 1
    assert payload["raw_saved"] == 0


@pytest.mark.unit
def test_cli_collect_replay_and_verify_parity_end_to_end(tmp_path: Path):
    raw_root = tmp_path / "raw"
    cp_root = tmp_path / "cp"
    collect_out = tmp_path / "collect.json"
    replay_out = tmp_path / "replay.json"
    parity_out = tmp_path / "parity.json"
    writer = _sql_writer(tmp_path)

    rc_collect = cli.main(
        [
            "--action", "collect",
            "--cadence", "list",
            "--league-ids", "13",
            "--include-changelogs", "false",
            "--raw-root", str(raw_root),
            "--checkpoint-root", str(cp_root),
            "--run-id", "cli-1",
            "--min-interval", "0",
            "--jitter", "0",
            "--output", str(collect_out),
        ],
        writer=writer,
        transport=_transport(),
    )
    assert rc_collect == 0
    collect_doc = json.loads(collect_out.read_text(encoding="utf-8"))
    assert collect_doc["status"] == "success"
    assert collect_doc["replay_parity_verified"] is True
    assert collect_doc["tables_rows"]["sofifa_player"] > 0

    # Zero-network replay using exact receipt entries.
    rc_replay = cli.main(
        [
            "--action", "replay",
            "--raw-root", str(raw_root),
            "--receipt", str(collect_out),
            "--run-id", "cli-replay-1",
            "--output", str(replay_out),
        ],
        writer=writer,
    )
    assert rc_replay == 0
    replay_doc = json.loads(replay_out.read_text(encoding="utf-8"))
    assert replay_doc["status"] == "success"
    assert replay_doc["fetched"] == 0
    assert replay_doc["committed_snapshots"] == 0

    # Clean verify-parity exits 0.
    rc_parity = cli.main(
        [
            "--action", "verify-parity",
            "--raw-root", str(raw_root),
            "--receipt", str(collect_out),
            "--run-id", "cli-parity-ok",
            "--output", str(parity_out),
        ],
        writer=writer,
    )
    assert rc_parity == 0
    assert json.loads(parity_out.read_text(encoding="utf-8"))["replay_parity_verified"] is True

    # Tamper Bronze -> verify-parity exits 1 and writes failed receipt.
    rows = writer.scan_table("bronze", PLAYER_TABLE, row_filter={"roster_id": "270012"}).to_pylist()
    bad = dict(rows[0])
    bad["overall_rating"] = 1
    writer.commit_batch([bad], build_write_spec(PLAYER_TABLE, roster_id="270012", mode="upsert_scope"))

    parity_fail_out = tmp_path / "parity_fail.json"
    rc_fail = cli.main(
        [
            "--action", "verify-parity",
            "--raw-root", str(raw_root),
            "--receipt", str(collect_out),
            "--run-id", "cli-parity-bad",
            "--output", str(parity_fail_out),
        ],
        writer=writer,
    )
    assert rc_fail == 1
    fail_doc = json.loads(parity_fail_out.read_text(encoding="utf-8"))
    assert fail_doc["status"] == "failed"
    assert fail_doc["failed"] == 1
