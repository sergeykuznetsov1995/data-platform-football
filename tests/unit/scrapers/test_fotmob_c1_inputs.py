"""Offline SqlCatalog unit tests for Zero-Trino FotMob C1 inputs materialization (#2729)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta
import json
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
from pyiceberg.catalog.sql import SqlCatalog
import pytest

from scrapers.base import trino_manager as base_trino
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.fotmob import c1_inputs as c1
from scrapers.fotmob.trino_instrumentation import FotMobIcebergWriter


pytestmark = pytest.mark.unit

DAY1 = date(2026, 11, 13)
DAY2 = date(2026, 11, 14)


class _FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 11, 15, 12, 0, 0, tzinfo=tz)


@pytest.fixture(autouse=True)
def _forbid_trino_and_freeze_clock(monkeypatch):
    monkeypatch.setattr(
        base_trino.TrinoTableManager,
        "_create_connection",
        lambda self: pytest.fail("Zero-Trino C1 refresh must not connect to Trino"),
    )
    monkeypatch.setattr(c1, "datetime", _FrozenDatetime)


@pytest.fixture
def sql_catalog(tmp_path: Path) -> SqlCatalog:
    wh = tmp_path / "wh"
    wh.mkdir()
    return SqlCatalog(
        "test_c1_sql_catalog",
        **{
            "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
            "warehouse": f"file://{wh}",
        },
    )


@pytest.fixture
def writer(sql_catalog: SqlCatalog) -> FotMobIcebergWriter:
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: sql_catalog,
    )
    return FotMobIcebergWriter(run_id="c1-test", pyiceberg_writer=pywriter)


def _seed_c1_sources(writer: FotMobIcebergWriter) -> None:
    # Match 5001: kickoff 2026-11-12T18:00:00Z -> deadline = 2026-11-13 20:00:00 (DAY1)
    # Unfinished window: [deadline - 23h, deadline) = [2026-11-12 21:00:00, 2026-11-13 20:00:00)
    writer.write_dataframe(
        pd.DataFrame(
            [
                # Unfinished observation inside [deadline - 23h, deadline)
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 5001,
                    "utc_time": "2026-11-12T18:00:00Z",
                    "finished": False,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-47-1",
                    "_observed_at": datetime(2026, 11, 12, 22, 0, 0),
                    "_ingested_at": datetime(2026, 11, 12, 22, 1, 0),
                },
                # Finished observation (current calendar batch)
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 5001,
                    "utc_time": "2026-11-12T18:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-47-2",
                    "_observed_at": datetime(2026, 11, 12, 23, 30, 0),
                    "_ingested_at": datetime(2026, 11, 12, 23, 31, 0),
                },
                # Sibling competition 55 on the same deadline_day (DAY1)
                {
                    "competition_id": 55,
                    "source_season_key": "2026/2027",
                    "match_id": 6001,
                    "utc_time": "2026-11-12T19:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-55-1",
                    "_observed_at": datetime(2026, 11, 12, 23, 45, 0),
                    "_ingested_at": datetime(2026, 11, 12, 23, 46, 0),
                },
            ]
        ),
        "bronze",
        c1.MATCHES,
        partition_spec=[
            ("competition_id", "identity"),
            ("source_season_key", "identity"),
        ],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "match_id": 5001,
                    "utc_time": "2026-11-12T18:00:00Z",
                    "_target_batch_id": "b-m-5001",
                    "_observed_at": datetime(2026, 11, 13, 0, 10, 0),
                    "_ingested_at": datetime(2026, 11, 13, 0, 12, 0),
                },
                {
                    "competition_id": "55",
                    "source_season_key": "2026/2027",
                    "match_id": 6001,
                    "utc_time": "2026-11-12T19:00:00Z",
                    "_target_batch_id": "b-m-6001",
                    "_observed_at": datetime(2026, 11, 13, 0, 20, 0),
                    "_ingested_at": datetime(2026, 11, 13, 0, 21, 0),
                },
            ]
        ),
        "bronze",
        c1.PAYLOADS,
        partition_spec=[
            ("competition_id", "identity"),
            ("source_season_key", "identity"),
        ],
        add_metadata=False,
    )
    ts = datetime(2026, 11, 12, 12, 0, 0)
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": "47",
                    "decision": "included",
                    "observed_at": ts,
                    "_target_batch_id": "b-sc-47",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "competition_id": "55",
                    "decision": "included",
                    "observed_at": ts,
                    "_target_batch_id": "b-sc-55",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                },
            ]
        ),
        "bronze",
        c1.SCOPE,
        partition_spec=[("competition_id", "identity")],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "is_latest": True,
                    "_target_batch_id": "b-se-47",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "competition_id": "55",
                    "source_season_key": "2026/2027",
                    "is_latest": True,
                    "_target_batch_id": "b-se-55",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                },
            ]
        ),
        "bronze",
        c1.SEASONS,
        partition_spec=[("competition_id", "identity")],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r0",
                    "target_type": "league_season",
                    "target_key": "tk-ls-47",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "batch_id": "b-ls-47-1",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": datetime(2026, 11, 12, 22, 1, 0),
                    "_ingested_at": datetime(2026, 11, 12, 22, 1, 0),
                },
                {
                    "run_id": "r1",
                    "target_type": "league_season",
                    "target_key": "tk-ls-47",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "batch_id": "b-ls-47-2",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": datetime(2026, 11, 12, 23, 31, 0),
                    "_ingested_at": datetime(2026, 11, 12, 23, 31, 0),
                },
                {
                    "run_id": "r1",
                    "target_type": "league_season",
                    "target_key": "tk-ls-55",
                    "competition_id": "55",
                    "source_season_key": "2026/2027",
                    "batch_id": "b-ls-55-1",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": datetime(2026, 11, 12, 23, 46, 0),
                    "_ingested_at": datetime(2026, 11, 12, 23, 46, 0),
                },
                {
                    "run_id": "r1",
                    "target_type": "competition_profile",
                    "target_key": "tk-sc-47",
                    "competition_id": "47",
                    "batch_id": "b-sc-47",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "run_id": "r1",
                    "target_type": "competition_profile",
                    "target_key": "tk-sc-55",
                    "competition_id": "55",
                    "batch_id": "b-sc-55",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "run_id": "r1",
                    "target_type": "competition_seasons",
                    "target_key": "tk-se-47",
                    "competition_id": "47",
                    "batch_id": "b-se-47",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "run_id": "r1",
                    "target_type": "competition_seasons",
                    "target_key": "tk-se-55",
                    "competition_id": "55",
                    "batch_id": "b-se-55",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "run_id": "na-1",
                    "target_type": "match",
                    "target_key": "tk-m-5001",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "entity_id": "5001",
                    "batch_id": "b-na-1",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "not_available",
                    "error_code": "source_data_not_found",
                    "completed_at": datetime(2026, 11, 12, 23, 35, 0),
                    "_ingested_at": datetime(2026, 11, 12, 23, 35, 0),
                },
                {
                    "run_id": "na-2",
                    "target_type": "match",
                    "target_key": "tk-m-5001",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "entity_id": "5001",
                    "batch_id": "b-na-2",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "not_available",
                    "error_code": "source_data_not_found",
                    "completed_at": datetime(2026, 11, 12, 23, 55, 0),
                    "_ingested_at": datetime(2026, 11, 12, 23, 55, 0),
                },
                {
                    "run_id": "r2",
                    "target_type": "match",
                    "target_key": "tk-m-5001",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "entity_id": "5001",
                    "batch_id": "b-m-5001",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": datetime(2026, 11, 13, 0, 12, 0),
                    "_ingested_at": datetime(2026, 11, 13, 0, 12, 0),
                },
                {
                    "run_id": "r2",
                    "target_type": "match",
                    "target_key": "tk-m-6001",
                    "competition_id": "55",
                    "source_season_key": "2026/2027",
                    "entity_id": "6001",
                    "batch_id": "b-m-6001",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": datetime(2026, 11, 13, 0, 21, 0),
                    "_ingested_at": datetime(2026, 11, 13, 0, 21, 0),
                },
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )


def _read_c1_rows(writer: FotMobIcebergWriter) -> list[dict]:
    return (
        writer._get_pyiceberg_writer()
        .scan_table("bronze", "fotmob_c1_inputs")
        .to_pylist()
    )


def test_c1_refuses_unbootstrapped_refresh(writer: FotMobIcebergWriter):
    with pytest.raises(RuntimeError, match="C1 requires an approved bootstrap"):
        c1.refresh(writer)


def test_c1_bootstrap_and_incremental_noop_on_sql_catalog(writer: FotMobIcebergWriter):
    _seed_c1_sources(writer)

    boot = c1.refresh(writer, first_day=DAY1, last_day=DAY2)
    assert boot["seasons"] == 2

    rows = _read_c1_rows(writer)
    inputs = {r["match_id"]: r for r in rows if r["kind"] == "input"}
    assert set(inputs) == {"5001", "6001"}

    m5001 = inputs["5001"]
    assert m5001["deadline_day"] == DAY1
    assert m5001["deadline"] == datetime(2026, 11, 13, 20, 0, 0)
    assert m5001["first_ingested"] == datetime(2026, 11, 13, 0, 12, 0)
    assert m5001["na_runs"] == 2
    assert m5001["na_spread_s"] == 1200
    assert m5001["success_count"] == 1
    assert m5001["first_ft"] == datetime(2026, 11, 12, 23, 30, 0)
    assert m5001["saw_unfinished"] == 1
    assert m5001["complete"] is True

    days = sorted(r["deadline_day"] for r in rows if r["kind"] == "day")
    assert days == [DAY1, DAY2]

    # Follow-up incremental refresh with 0 source changes touches 0 seasons and preserves sibling inputs.
    noop = c1.refresh(writer)
    assert noop["seasons"] == 0
    rows_after = _read_c1_rows(writer)
    inputs_after = {r["match_id"]: r for r in rows_after if r["kind"] == "input"}
    assert set(inputs_after) == {"5001", "6001"}
    assert inputs_after["5001"]["generation"] == boot["generation"]


def test_c1_incremental_cancellation_deletes_old_input_preserving_siblings(
    writer: FotMobIcebergWriter,
):
    _seed_c1_sources(writer)
    boot = c1.refresh(writer, first_day=DAY1, last_day=DAY2)

    # Cancel match 5001 in a new calendar batch for competition 47; competition 55 is untouched.
    ts_cancel = datetime(2026, 11, 14, 10, 0, 0)
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 5001,
                    "utc_time": "2026-11-12T18:00:00Z",
                    "finished": False,
                    "cancelled": True,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-47-cancel",
                    "_observed_at": ts_cancel,
                    "_ingested_at": ts_cancel,
                }
            ]
        ),
        "bronze",
        c1.MATCHES,
        partition_spec=[
            ("competition_id", "identity"),
            ("source_season_key", "identity"),
        ],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r-cancel",
                    "target_type": "league_season",
                    "target_key": "tk-ls-47",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "batch_id": "b-ls-47-cancel",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts_cancel,
                    "_ingested_at": ts_cancel,
                }
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )

    delta = c1.refresh(writer)
    assert delta["seasons"] == 1
    rows = _read_c1_rows(writer)
    inputs = {r["match_id"]: r for r in rows if r["kind"] == "input"}
    # Cancelled 5001 is deleted (not left behind or stored with complete=False), while 6001 survives untouched!
    assert set(inputs) == {"6001"}
    assert inputs["6001"]["generation"] == boot["generation"]
    assert all(r["complete"] is True for r in rows)


def test_c1_shared_match_id_cross_season_closure_on_sql_catalog(
    writer: FotMobIcebergWriter,
):
    _seed_c1_sources(writer)
    # Also add match 5001 into a secondary competition/stage (88, "2026/2027").
    ts = datetime(2026, 11, 12, 23, 30, 0)
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 88,
                    "source_season_key": "2026/2027",
                    "match_id": 5001,
                    "utc_time": "2026-11-12T18:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-88-1",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                }
            ]
        ),
        "bronze",
        c1.MATCHES,
        partition_spec=[
            ("competition_id", "identity"),
            ("source_season_key", "identity"),
        ],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": "88",
                    "decision": "included",
                    "observed_at": ts,
                    "_target_batch_id": "b-sc-88",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                }
            ]
        ),
        "bronze",
        c1.SCOPE,
        partition_spec=[("competition_id", "identity")],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": "88",
                    "source_season_key": "2026/2027",
                    "is_latest": True,
                    "_target_batch_id": "b-se-88",
                    "_observed_at": ts,
                    "_ingested_at": ts,
                }
            ]
        ),
        "bronze",
        c1.SEASONS,
        partition_spec=[("competition_id", "identity")],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r1",
                    "target_type": "league_season",
                    "target_key": "tk-ls-88",
                    "competition_id": "88",
                    "source_season_key": "2026/2027",
                    "batch_id": "b-ls-88-1",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "run_id": "r1",
                    "target_type": "competition_profile",
                    "target_key": "tk-sc-88",
                    "competition_id": "88",
                    "batch_id": "b-sc-88",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts,
                    "_ingested_at": ts,
                },
                {
                    "run_id": "r1",
                    "target_type": "competition_seasons",
                    "target_key": "tk-se-88",
                    "competition_id": "88",
                    "batch_id": "b-se-88",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts,
                    "_ingested_at": ts,
                },
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )

    c1.refresh(writer, first_day=DAY1, last_day=DAY2)

    # Append a second match success manifest ONLY under competition 47 for shared match_id 5001.
    ts2 = datetime(2026, 11, 13, 6, 0, 0)
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r3",
                    "target_type": "match",
                    "target_key": "tk-m-5001",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "entity_id": "5001",
                    "batch_id": "b-m-5001",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts2,
                    "_ingested_at": ts2,
                }
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )

    delta = c1.refresh(writer)
    # Fixed-point closure expands from (47, 2026/2027) via match_id=5001 to (88, 2026/2027), leaving (55, 2026/2027) untouched.
    assert delta["seasons"] == 2
    shared_rows = [
        r for r in _read_c1_rows(writer) if r["kind"] == "input" and r["match_id"] == "5001"
    ]
    assert {r["competition_id"] for r in shared_rows} == {"47", "88"}
    assert all(r["success_count"] == 2 for r in shared_rows)


def test_c1_split_checkpoint_roundtrip_and_shrink_cleanup_on_sql_catalog(
    writer: FotMobIcebergWriter,
):
    _seed_c1_sources(writer)
    ts = datetime(2026, 11, 12, 12, 0, 0)
    # Seed 1,500 season rows so checkpoint_json exceeds 32 KB and splits into checkpoint_part rows.
    many_seasons = [
        {
            "competition_id": "47",
            "source_season_key": f"season-long-key-{idx:04d}-padding",
            "is_latest": False,
            "_target_batch_id": "b-se-many",
            "_observed_at": ts,
            "_ingested_at": ts,
        }
        for idx in range(1500)
    ]
    writer.write_dataframe(
        pd.DataFrame(many_seasons),
        "bronze",
        c1.SEASONS,
        partition_spec=[("competition_id", "identity")],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r-many",
                    "target_type": "competition_seasons",
                    "target_key": "tk-se-many",
                    "competition_id": "47",
                    "batch_id": "b-se-many",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts,
                    "_ingested_at": ts,
                }
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )

    c1.refresh(writer, first_day=DAY1, last_day=DAY2)
    controls_big = c1._read_controls_pyiceberg(writer._get_pyiceberg_writer())
    parts_big = [r for r in controls_big if r[3] == "checkpoint_part"]
    assert len(parts_big) >= 2
    parsed_big = c1._read_checkpoint(controls_big)
    assert len(parsed_big["seasons_latest"]) >= 1502

    # Incremental refresh reads the split checkpoint cleanly.
    assert c1.refresh(writer)["seasons"] == 0


def test_c1_seamless_upgrade_from_trino_16hex_checkpoint_without_full_rebuild(
    writer: FotMobIcebergWriter,
):
    from pyiceberg.expressions import EqualTo
    from pyiceberg.io.pyarrow import schema_to_pyarrow
    from scrapers.base.pyiceberg_writer import rows_to_aligned_arrow
    from scrapers.fotmob.trino_instrumentation import coerce_rows_for_arrow_schema

    _seed_c1_sources(writer)
    c1.refresh(writer, first_day=DAY1, last_day=DAY2)

    pywriter = writer._get_pyiceberg_writer()
    controls = c1._read_controls_pyiceberg(pywriter)
    ckpt = c1._read_checkpoint(controls)
    # Replace 64-char SHA-256 digests with synthetic 16-char Trino checksums.
    for tbl_name in (c1.MATCHES, c1.PAYLOADS):
        ckpt["files"][tbl_name] = [
            [cid, sk, "0123456789abcdef"] for cid, sk, _ in ckpt["files"][tbl_name]
        ]
    ckpt_json = json.dumps(ckpt, sort_keys=True)
    gen = c1.hashlib.sha256(ckpt_json.encode()).hexdigest()
    c1_tbl = pywriter.load_table("bronze", "fotmob_c1_inputs")
    pa_schema = schema_to_pyarrow(c1_tbl.schema())
    ctrl_row = coerce_rows_for_arrow_schema(
        [
            {
                "deadline_day": c1.CONTROL_DAY,
                "kind": "checkpoint",
                "generation": gen,
                "complete": True,
                "checkpoint_json": ckpt_json,
                "published_at": datetime(2026, 11, 14, 0, 0, 0),
            }
        ],
        pa_schema,
    )
    with c1_tbl.transaction() as tx:
        tx.delete(EqualTo("deadline_day", c1.CONTROL_DAY))
        tx.append(rows_to_aligned_arrow(ctrl_row, pa_schema))

    # Case 1: Unchanged snapshots -> 0 seasons rebuilt, checkpoint upgraded to 64-char SHA-256!
    upgraded = c1.refresh(writer)
    assert upgraded["seasons"] == 0
    upgraded_ckpt = c1._read_checkpoint(c1._read_controls_pyiceberg(pywriter))
    assert all(
        len(digest) == 64
        for tbl_name in (c1.MATCHES, c1.PAYLOADS)
        for _, _, digest in upgraded_ckpt["files"][tbl_name]
    )

    # Case 2: Re-inject 16-char Trino checksums AND append a future match (deadline_day > last_day)
    # in competition 47 so old_sid != new_sid AND future_days touched_filter is exercised!
    trino_ckpt_2 = json.loads(json.dumps(upgraded_ckpt))
    for tbl_name in (c1.MATCHES, c1.PAYLOADS):
        trino_ckpt_2["files"][tbl_name] = [
            [cid, sk, "fedcba9876543210"] for cid, sk, _ in trino_ckpt_2["files"][tbl_name]
        ]
    ckpt2_json = json.dumps(trino_ckpt_2, sort_keys=True)
    gen2 = c1.hashlib.sha256(ckpt2_json.encode()).hexdigest()
    c1_tbl = pywriter.load_table("bronze", "fotmob_c1_inputs")
    pa_schema = schema_to_pyarrow(c1_tbl.schema())
    with c1_tbl.transaction() as tx:
        tx.delete(EqualTo("deadline_day", c1.CONTROL_DAY))
        tx.append(
            rows_to_aligned_arrow(
                coerce_rows_for_arrow_schema(
                    [
                        {
                            "deadline_day": c1.CONTROL_DAY,
                            "kind": "checkpoint",
                            "generation": gen2,
                            "complete": True,
                            "checkpoint_json": ckpt2_json,
                            "published_at": datetime(2026, 11, 14, 1, 0, 0),
                        }
                    ],
                    pa_schema,
                ),
                pa_schema,
            )
        )

    ts_future = datetime(2026, 11, 14, 2, 0, 0)
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 5001,
                    "utc_time": "2026-11-12T18:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-47-future",
                    "_observed_at": ts_future,
                    "_ingested_at": ts_future,
                },
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 5099,
                    "utc_time": "2026-11-25T18:00:00Z",
                    "finished": False,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-47-future",
                    "_observed_at": ts_future,
                    "_ingested_at": ts_future,
                },
            ]
        ),
        "bronze",
        c1.MATCHES,
        partition_spec=[
            ("competition_id", "identity"),
            ("source_season_key", "identity"),
        ],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r-future",
                    "target_type": "league_season",
                    "target_key": "tk-ls-47",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "batch_id": "b-ls-47-future",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts_future,
                    "_ingested_at": ts_future,
                }
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )

    # Only (47, 2026/2027) changed; (55, 2026/2027) was NOT falsely rebuilt!
    moved_upgrade = c1.refresh(writer)
    assert moved_upgrade["seasons"] == 1
    future_inputs = {
        r["match_id"]: r for r in _read_c1_rows(writer) if r["kind"] == "input"
    }
    assert set(future_inputs) == {"5001", "5099", "6001"}
    assert future_inputs["5099"]["deadline_day"] == date(2026, 11, 26)


def test_c1_lock_hold_overrun_fails_closed_before_commit(
    monkeypatch,
    writer: FotMobIcebergWriter,
):
    _seed_c1_sources(writer)
    c1.refresh(writer, first_day=DAY1, last_day=DAY2)
    before_controls = c1._read_controls_pyiceberg(writer._get_pyiceberg_writer())

    clock = SimpleNamespace(now=100.0)
    monkeypatch.setattr(c1, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(c1, "C1_MAX_LOCK_HOLD_SECONDS", 10.0)

    @contextmanager
    def slow_lock():
        yield SimpleNamespace(check=lambda: setattr(clock, "now", clock.now + 20.0))

    with pytest.raises(c1.C1LockHoldOverrun):
        c1.refresh(writer, writer_lock=slow_lock)

    after_controls = c1._read_controls_pyiceberg(writer._get_pyiceberg_writer())
    assert after_controls == before_controls


def test_c1_manifest_changes_replace_compaction_append_fast_path_and_delete_fallback(
    writer: FotMobIcebergWriter,
):
    from pyiceberg.expressions import EqualTo

    _seed_c1_sources(writer)
    pywriter = writer._get_pyiceberg_writer()
    manifest_tbl = pywriter.load_table("bronze", c1.MANIFEST)
    snap_0 = int(manifest_tbl.current_snapshot().snapshot_id)

    # 1) Pure APPEND adds 1 match manifest -> fast path reads ONLY appended file and returns it.
    ts_app = datetime(2026, 11, 14, 5, 0, 0)
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r-app",
                    "target_type": "match",
                    "target_key": "tk-m-5001",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "entity_id": "5001",
                    "batch_id": "b-m-5001-2",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts_app,
                    "_ingested_at": ts_app,
                }
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )
    manifest_tbl = pywriter.load_table("bronze", c1.MANIFEST)
    snap_app = int(manifest_tbl.current_snapshot().snapshot_id)
    assert c1._manifest_changes_pyiceberg(manifest_tbl, snap_0, snap_app, None) == [
        ("47", "2026/2027", "match", "5001")
    ]

    # 2) Pure REPLACE rewrite preserving exact rows and schema -> returns [] immediately.
    manifest_tbl = pywriter.load_table("bronze", c1.MANIFEST)
    all_arrow = manifest_tbl.scan().to_arrow()
    with manifest_tbl.transaction() as tx:
        tx.delete(EqualTo("parser_version", c1.PARSER_VERSION))
        tx.append(all_arrow)
    manifest_tbl = pywriter.load_table("bronze", c1.MANIFEST)
    snap_overwrite = int(manifest_tbl.current_snapshot().snapshot_id)
    # In PyIceberg transaction(delete + append), operation is 'overwrite', NOT 'replace',
    # so this also exercises the fallback identical-row cancellation path -> []!
    assert c1._manifest_changes_pyiceberg(manifest_tbl, snap_app, snap_overwrite, None) == []

    # Verify synthetic 'replace' with matching counts returns [] via ancestry fast path,
    # whereas 'replace' with mismatched counts falls back to comparison.
    orig_snap_by_id = manifest_tbl.snapshot_by_id
    fake_props = {
        "deleted-data-files": "2",
        "added-data-files": "1",
        "added-records": "12",
        "deleted-records": "12",
    }
    fake_snap = SimpleNamespace(
        snapshot_id=999001,
        parent_snapshot_id=snap_app,
        schema_id=manifest_tbl.current_snapshot().schema_id,
        summary=SimpleNamespace(operation=SimpleNamespace(value="replace"), additional_properties=fake_props),
    )
    manifest_tbl.snapshot_by_id = lambda sid: fake_snap if sid == 999001 else orig_snap_by_id(sid)
    ancestry_ok = c1._pyiceberg_classify_ancestry(manifest_tbl, snap_app, 999001)
    assert ancestry_ok is not None and not ancestry_ok["appends"]

    bad_props = {**fake_props, "added-records": "11"}
    fake_bad_snap = SimpleNamespace(
        snapshot_id=999002,
        parent_snapshot_id=snap_app,
        schema_id=manifest_tbl.current_snapshot().schema_id,
        summary=SimpleNamespace(operation=SimpleNamespace(value="replace"), additional_properties=bad_props),
    )
    manifest_tbl.snapshot_by_id = lambda sid: fake_bad_snap if sid == 999002 else orig_snap_by_id(sid)
    assert c1._pyiceberg_classify_ancestry(manifest_tbl, snap_app, 999002) is None


def test_c1_refresh_compaction_noop_lazy_inputs_and_touched_date_pruning(
    writer: FotMobIcebergWriter,
    monkeypatch,
):
    from pyiceberg.expressions import EqualTo

    _seed_c1_sources(writer)
    boot = c1.refresh(writer, first_day=DAY1, last_day=DAY2)
    assert boot["seasons"] == 2

    # Force a future match so future_days partition exists (> last_day).
    ts_fut = datetime(2026, 11, 14, 2, 0, 0)
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 5001,
                    "utc_time": "2026-11-12T18:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-47-fut",
                    "_observed_at": ts_fut,
                    "_ingested_at": ts_fut,
                },
                {
                    "competition_id": 47,
                    "source_season_key": "2026/2027",
                    "match_id": 5099,
                    "utc_time": "2026-11-25T18:00:00Z",
                    "finished": False,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-47-fut",
                    "_observed_at": ts_fut,
                    "_ingested_at": ts_fut,
                },
            ]
        ),
        "bronze",
        c1.MATCHES,
        partition_spec=[("competition_id", "identity"), ("source_season_key", "identity")],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r-fut",
                    "target_type": "league_season",
                    "target_key": "tk-ls-47",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "batch_id": "b-ls-47-fut",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts_fut,
                    "_ingested_at": ts_fut,
                }
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )
    assert c1.refresh(writer)["seasons"] == 1

    # On a quiet run (0 changes in sources), lazy _get_target_inputs must NOT call _c1_scan_existing_inputs!
    def fail_if_called(*args, **kwargs):
        raise AssertionError("_c1_scan_existing_inputs must be skipped on quiet refresh")

    monkeypatch.setattr(c1, "_c1_scan_existing_inputs", fail_if_called)
    quiet = c1.refresh(writer)
    assert quiet["seasons"] == 0

    # _c1_scan_existing_touched with future_days=() prunes future partition 2026-11-26 completely.
    c1_tbl = writer._get_pyiceberg_writer().load_table("bronze", "fotmob_c1_inputs")
    touched_no_fut = c1._c1_scan_existing_touched(c1_tbl, DAY1, DAY2, ())
    assert all(r["match_id"] != "5099" for r in touched_no_fut)
    touched_with_fut = c1._c1_scan_existing_touched(c1_tbl, DAY1, DAY2, (date(2026, 11, 26),))
    assert any(r["match_id"] == "5099" for r in touched_with_fut)

    # _c1_scan_snapshot_for_pairs supports unpartitioned fallback + integer epoch-day helper.
    matches_tbl = writer._get_pyiceberg_writer().load_table("bronze", c1.MATCHES)
    matches_sid = int(matches_tbl.current_snapshot().snapshot_id)
    assert c1._c1_scan_snapshot_for_pairs(
        matches_tbl, c1.MATCHES, matches_sid, ("match_id",), {(55, "2026/2027")}
    ).to_pylist() == [{"match_id": 6001}]
    monkeypatch.setattr(c1, "_c1_identity_partition_indexes", lambda *a, **kw: {})
    assert c1._c1_scan_snapshot_for_pairs(
        matches_tbl, c1.MATCHES, matches_sid, ("match_id",), {(55, "2026/2027")}
    ).to_pylist() == [{"match_id": 6001}]
    assert c1._c1_partition_date(0) == c1.CONTROL_DAY
    assert c1._c1_partition_date(20770) == date(2026, 11, 13)


def test_c1_scan_snapshot_for_ids_bounds_pruning_and_fail_closed(
    monkeypatch,
    writer: FotMobIcebergWriter,
):
    from pyiceberg.expressions import EqualTo
    from pyiceberg.types import LongType

    _seed_c1_sources(writer)
    # Write a second matches file in season (48, 2026/2027) with higher match_id range [9001..9002]
    # and a matching manifest row with entity_id="9001".
    ts_hi = datetime(2026, 11, 14, 10, 0, 0)
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "competition_id": 48,
                    "source_season_key": "2026/2027",
                    "match_id": 9001,
                    "utc_time": "2026-11-11T18:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-48",
                    "_observed_at": ts_hi,
                    "_ingested_at": ts_hi,
                },
                {
                    "competition_id": 48,
                    "source_season_key": "2026/2027",
                    "match_id": 9002,
                    "utc_time": "2026-11-11T20:00:00Z",
                    "finished": True,
                    "cancelled": False,
                    "postponed": "false",
                    "_target_batch_id": "b-ls-48",
                    "_observed_at": ts_hi,
                    "_ingested_at": ts_hi,
                },
            ]
        ),
        "bronze",
        c1.MATCHES,
        partition_spec=[("competition_id", "identity"), ("source_season_key", "identity")],
        add_metadata=False,
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": "r-hi",
                    "target_type": "match",
                    "target_key": "tk-9001",
                    "competition_id": "48",
                    "source_season_key": "2026/2027",
                    "entity_id": "9001",
                    "batch_id": "b-9001",
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts_hi,
                    "_ingested_at": ts_hi,
                }
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )

    pywriter = writer._get_pyiceberg_writer()
    matches_tbl = pywriter.load_table("bronze", c1.MATCHES)
    matches_sid = int(matches_tbl.current_snapshot().snapshot_id)
    manifest_tbl = pywriter.load_table("bronze", c1.MANIFEST)
    manifest_sid = int(manifest_tbl.current_snapshot().snapshot_id)

    seen_stream_tasks: list[int] = []
    orig_stream = c1.stream_pyiceberg_tasks

    def tracking_stream(tbl, tasks, *args, **kwargs):
        seen_stream_tasks.append(len(tasks))
        return orig_stream(tbl, tasks, *args, **kwargs)

    monkeypatch.setattr(c1, "stream_pyiceberg_tasks", tracking_stream)

    # 1) Long match_id lookup: only the file containing [9001..9002] survives bounds pruning!
    got_matches = c1._c1_scan_snapshot_for_ids(
        matches_tbl,
        c1.MATCHES,
        matches_sid,
        ("competition_id", "source_season_key"),
        "match_id",
        {"9001"},
    )
    assert got_matches == [{"competition_id": 48, "source_season_key": "2026/2027"}]
    assert seen_stream_tasks[-1] == 1

    # 2) String entity_id lookup with partition_filter preserves partition + string bounds pruning!
    seen_stream_tasks.clear()
    got_manifest = c1._c1_scan_snapshot_for_ids(
        manifest_tbl,
        c1.MANIFEST,
        manifest_sid,
        ("entity_id", "status", "error_code", "run_id", "completed_at"),
        "entity_id",
        ["9001"],
        partition_filter=EqualTo("target_type", "match"),
    )
    assert len(got_manifest) == 1
    assert got_manifest[0]["entity_id"] == "9001"
    assert got_manifest[0]["status"] == "success"
    assert got_manifest[0]["run_id"] == "r-hi"
    assert seen_stream_tasks[-1] == 1

    # 3) Disjoint target IDs prune ALL files without opening any Parquet file!
    seen_stream_tasks.clear()
    assert c1._c1_scan_snapshot_for_ids(
        matches_tbl,
        c1.MATCHES,
        matches_sid,
        ("competition_id", "source_season_key"),
        "match_id",
        {"999999999"},
    ) == []
    assert seen_stream_tasks == []

    # 4) Unrepresentable IDs for LongType short-circuit cleanly without scanning!
    assert isinstance(matches_tbl.schema().find_field("match_id").field_type, LongType)
    assert c1._c1_scan_snapshot_for_ids(
        matches_tbl,
        c1.MATCHES,
        matches_sid,
        ("competition_id", "source_season_key"),
        "match_id",
        {"not-an-int", "001"},
    ) == []
    assert seen_stream_tasks == []

    # 5) Missing lower/upper bounds fail closed (keep tasks and still find exact row)!
    orig_plan_files = matches_tbl.scan

    class _NoBoundsScan:
        def __init__(self, inner):
            self._inner = inner

        def plan_files(self):
            tasks = list(self._inner.plan_files())
            for tk in tasks:
                if tk.file.lower_bounds:
                    tk.file.lower_bounds.clear()
                if tk.file.upper_bounds:
                    tk.file.upper_bounds.clear()
            return tasks

    monkeypatch.setattr(matches_tbl, "scan", lambda *a, **kw: _NoBoundsScan(orig_plan_files(*a, **kw)))
    assert c1._c1_scan_snapshot_for_ids(
        matches_tbl,
        c1.MATCHES,
        matches_sid,
        ("competition_id", "source_season_key"),
        "match_id",
        {"9001"},
    ) == [{"competition_id": 48, "source_season_key": "2026/2027"}]
    assert len(seen_stream_tasks[-1:] or []) == 1 and seen_stream_tasks[-1] >= 2


def _append_matches(writer: FotMobIcebergWriter, rows: list[dict]) -> None:
    writer.write_dataframe(
        pd.DataFrame(rows),
        "bronze",
        c1.MATCHES,
        partition_spec=[
            ("competition_id", "identity"),
            ("source_season_key", "identity"),
        ],
        add_metadata=False,
    )


def _append_cancel_of_5001(writer: FotMobIcebergWriter, batch_id: str) -> None:
    ts_cancel = datetime(2026, 11, 14, 10, 0, 0)
    _append_matches(
        writer,
        [
            {
                "competition_id": 47,
                "source_season_key": "2026/2027",
                "match_id": 5001,
                "utc_time": "2026-11-12T18:00:00Z",
                "finished": False,
                "cancelled": True,
                "postponed": "false",
                "_target_batch_id": batch_id,
                "_observed_at": ts_cancel,
                "_ingested_at": ts_cancel,
            }
        ],
    )
    writer.write_dataframe(
        pd.DataFrame(
            [
                {
                    "run_id": f"r-{batch_id}",
                    "target_type": "league_season",
                    "target_key": "tk-ls-47",
                    "competition_id": "47",
                    "source_season_key": "2026/2027",
                    "batch_id": batch_id,
                    "parser_version": c1.PARSER_VERSION,
                    "status": "success",
                    "completed_at": ts_cancel,
                    "_ingested_at": ts_cancel,
                }
            ]
        ),
        "bronze",
        c1.MANIFEST,
        partition_spec=[("target_type", "identity")],
        add_metadata=False,
    )


def test_c1_scan_snapshot_for_pairs_returns_requested_rows_as_arrow(
    writer: FotMobIcebergWriter,
    monkeypatch,
):
    _seed_c1_sources(writer)
    _append_matches(
        writer,
        [
            {
                "competition_id": 47,
                "source_season_key": "2026/2027",
                "match_id": 5002,
                "utc_time": "2026-11-12T20:00:00Z",
                "finished": None,
                "cancelled": False,
                "postponed": "false",
                "_target_batch_id": None,
                "_observed_at": datetime(2026, 11, 12, 23, 0, 0),
                "_ingested_at": datetime(2026, 11, 12, 23, 1, 0),
            }
        ],
    )
    matches_tbl = writer._get_pyiceberg_writer().load_table("bronze", c1.MATCHES)
    matches_sid = int(matches_tbl.current_snapshot().snapshot_id)
    columns = ("match_id", "finished", "_target_batch_id", "not_a_column")
    expected = [
        {"match_id": 5001, "finished": False, "_target_batch_id": "b-ls-47-1", "not_a_column": None},
        {"match_id": 5001, "finished": True, "_target_batch_id": "b-ls-47-2", "not_a_column": None},
        {"match_id": 5002, "finished": None, "_target_batch_id": None, "not_a_column": None},
    ]

    def scan(pairs):
        rows = c1._c1_scan_snapshot_for_pairs(
            matches_tbl, c1.MATCHES, matches_sid, columns, pairs
        ).to_pylist()
        return sorted(rows, key=lambda r: (r["match_id"], str(r["_target_batch_id"])))

    assert scan({("47", "2026/2027")}) == expected
    assert scan({("47", "2026/2027"), ("47", "1999/2000")}) == expected
    assert scan({("99", "2026/2027")}) == []
    assert c1._c1_scan_snapshot_for_pairs(
        matches_tbl, c1.MATCHES, matches_sid, columns, set()
    ).to_pylist() == []
    # Files without identity (cid, season) partitions take the row-filter path.
    monkeypatch.setattr(c1, "_c1_identity_partition_indexes", lambda *a, **kw: {})
    assert scan({("47", "2026/2027")}) == expected
    assert scan({("47", "2026/2027"), ("55", "1999/2000")}) == expected


def test_c1_arrow_scan_tasks_streams_batches(writer: FotMobIcebergWriter):
    _seed_c1_sources(writer)
    matches_tbl = writer._get_pyiceberg_writer().load_table("bronze", c1.MATCHES)
    tasks = list(matches_tbl.scan().plan_files())

    batches = c1._c1_arrow_scan_tasks(matches_tbl, tasks, ("match_id",))

    # An iterator, not a materialised list of every batch.
    assert iter(batches) is batches
    assert sorted(
        mid for batch in batches for mid in batch.column("match_id").to_pylist()
    ) == [5001, 5001, 6001]


def test_c1_calendar_skips_rows_of_uncommitted_or_null_batches(
    writer: FotMobIcebergWriter,
):
    _seed_c1_sources(writer)
    late = datetime(2026, 11, 13, 1, 0, 0)
    common = {
        "competition_id": 47,
        "source_season_key": "2026/2027",
        "match_id": 5001,
        "utc_time": "2026-11-12T18:00:00Z",
        "finished": None,
        "cancelled": True,
        "postponed": "false",
        "_observed_at": late,
        "_ingested_at": late,
    }
    # Later cancellations that no committed league_season batch backs.
    _append_matches(
        writer,
        [
            {**common, "_target_batch_id": None},
            {**common, "_target_batch_id": ""},
            {**common, "_target_batch_id": "b-ls-47-uncommitted"},
        ],
    )

    boot = c1.refresh(writer, first_day=DAY1, last_day=DAY2)

    assert boot["seasons"] == 2
    inputs = {r["match_id"]: r for r in _read_c1_rows(writer) if r["kind"] == "input"}
    assert set(inputs) == {"5001", "6001"}
    assert inputs["5001"]["first_ft"] == datetime(2026, 11, 12, 23, 30, 0)
    assert inputs["5001"]["saw_unfinished"] == 1


def _c1_snapshot_id(writer: FotMobIcebergWriter) -> int:
    tbl = writer._get_pyiceberg_writer().load_table("bronze", "fotmob_c1_inputs")
    return int(tbl.current_snapshot().snapshot_id)


def test_c1_refresh_defers_large_rebuild_while_wave_runs(
    writer: FotMobIcebergWriter,
    monkeypatch,
):
    _seed_c1_sources(writer)
    c1.refresh(writer, first_day=DAY1, last_day=DAY2)
    _append_cancel_of_5001(writer, "b-ls-47-cancel")
    published = _c1_snapshot_id(writer)
    rows_before = _read_c1_rows(writer)
    monkeypatch.setattr(c1, "_wave_running_now", lambda: True)
    monkeypatch.setattr(c1, "C1_WAVE_SKIP_MIN_SEASONS", 0)

    skipped = c1.refresh(writer, defer_large_during_wave=True)

    assert skipped == {"skipped": "wave_running", "seasons": 1, "rows": 0}
    assert _c1_snapshot_id(writer) == published
    assert _read_c1_rows(writer) == rows_before

    # At or below the threshold the same change publishes during the wave, and
    # the untouched checkpoint still carries it.
    monkeypatch.setattr(c1, "C1_WAVE_SKIP_MIN_SEASONS", 1)
    delta = c1.refresh(writer, defer_large_during_wave=True)
    assert delta["seasons"] == 1
    inputs = {r["match_id"] for r in _read_c1_rows(writer) if r["kind"] == "input"}
    assert inputs == {"6001"}


def test_c1_refresh_stops_deferring_when_publication_is_stale(
    writer: FotMobIcebergWriter,
    monkeypatch,
):
    _seed_c1_sources(writer)
    c1.refresh(writer, first_day=DAY1, last_day=DAY2)
    _append_cancel_of_5001(writer, "b-ls-47-cancel")
    monkeypatch.setattr(c1, "_wave_running_now", lambda: True)
    monkeypatch.setattr(c1, "C1_WAVE_SKIP_MIN_SEASONS", 0)
    monkeypatch.setattr(c1, "C1_WAVE_SKIP_MAX_STALE_SECONDS", 0)

    assert c1.refresh(writer, defer_large_during_wave=True)["seasons"] == 1
    # Without the flag (bootstrap, manual runs) nothing is deferred either.
    monkeypatch.setattr(c1, "C1_WAVE_SKIP_MAX_STALE_SECONDS", 6 * 3600)
    _append_cancel_of_5001(writer, "b-ls-47-cancel-2")
    assert c1.refresh(writer)["seasons"] == 1


def test_c1_wave_probe_failure_means_no_running_wave(monkeypatch):
    from scrapers.fotmob import maintenance

    def broken_probe(*args, **kwargs):
        raise OSError("metadb unreachable")

    monkeypatch.setattr(maintenance, "probe_wave", broken_probe)
    assert c1._wave_running_now() is False
    monkeypatch.setattr(maintenance, "probe_wave", lambda *a, **kw: (True, None))
    assert c1._wave_running_now() is True
