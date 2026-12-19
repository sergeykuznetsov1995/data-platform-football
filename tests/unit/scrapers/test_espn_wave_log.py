"""Offline SqlCatalog unit tests for ``scrapers.espn.wave_log`` (#2730)."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from scrapers.espn import trino_manager, wave_log

pytestmark = pytest.mark.unit


@pytest.fixture()
def sql_writer(tmp_path: Path) -> trino_manager.EspnIcebergWriter:
    wh = tmp_path / "warehouse"
    wh.mkdir()
    catalog = SqlCatalog(
        "test_espn_wave_log_sql",
        uri=f"sqlite:///{tmp_path / 'catalog.db'}",
        warehouse=wh.as_uri(),
    )
    return trino_manager.EspnIcebergWriter(
        catalog_factory=lambda: catalog,
        bronze_writer_backend="pyiceberg",
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )


def test_ensure_and_write_wave_log_across_day_partitions_sql_catalog(
    sql_writer: trino_manager.EspnIcebergWriter,
) -> None:
    wave_log.ensure_wave_log_table(sql_writer)
    table = sql_writer.pyiceberg_writer._open_catalog().load_table(
        f"ops.{wave_log.WAVE_LOG_TABLE_NAME}"
    )
    part_fields = table.spec().fields
    assert len(part_fields) == 1
    assert str(part_fields[0].transform) == "day"

    day1_rows = wave_log.wave_log_rows(
        [
            {
                "slug": "eng.1",
                "season_year": 2025,
                "state": "green",
                "matches": 4,
                "first_error": None,
            }
        ],
        [],
        SimpleNamespace(red=False, reason=None),
        run_id="run-1",
        started_at=datetime(2026, 4, 18, 12, 0, 0),
        finished_at=datetime(2026, 4, 18, 12, 2, 0),
    )
    day2_rows = wave_log.wave_log_rows(
        [
            {
                "slug": "esp.1",
                "season_year": 2025,
                "state": "red",
                "matches": 1,
                "first_error": "http_503",
            }
        ],
        ["mapped_task_2"],
        SimpleNamespace(red=True, reason="1 red tournament"),
        run_id="run-2",
        started_at=datetime(2026, 4, 19, 8, 30, 0),
        finished_at=datetime(2026, 4, 19, 8, 31, 0),
        window="20260418-20260419",
    )

    assert wave_log.write_wave_log(sql_writer, []) == 0
    assert wave_log.write_wave_log(sql_writer, day1_rows) == 2
    assert wave_log.write_wave_log(sql_writer, day2_rows) == 3

    stored = trino_manager.scan_pyiceberg_rows(
        sql_writer.pyiceberg_writer,
        "ops",
        wave_log.WAVE_LOG_TABLE_NAME,
        columns=tuple(name for name, _ in wave_log.WAVE_LOG_COLUMNS),
    )
    assert len(stored) == 5
    by_key = {(r["run_id"], r["slug"]): r for r in stored}
    assert by_key[("run-1", wave_log.WAVE_ROW)]["state"] == "green"
    assert by_key[("run-1", wave_log.WAVE_ROW)]["matches"] == 4
    assert by_key[("run-2", wave_log.WAVE_ROW)]["state"] == "red"
    assert (
        by_key[("run-2", wave_log.WAVE_ROW)]["first_error"]
        == "1 red tournament; 20260418-20260419"
    )
    assert by_key[("run-2", "mapped_task_2")]["state"] == "red"
    assert (
        by_key[("run-2", "mapped_task_2")]["first_error"]
        == "task ended without an outcome"
    )


def test_write_wave_log_autocreates_missing_table(
    sql_writer: trino_manager.EspnIcebergWriter,
) -> None:
    rows = wave_log.wave_log_rows(
        [],
        [],
        SimpleNamespace(red=False, reason=None),
        run_id="run-auto",
        started_at=None,
        finished_at=datetime(2026, 4, 19, 10, 0, 0),
    )
    assert wave_log.write_wave_log(sql_writer, rows) == 1
    stored = trino_manager.scan_pyiceberg_rows(
        sql_writer.pyiceberg_writer,
        "ops",
        wave_log.WAVE_LOG_TABLE_NAME,
        columns=tuple(name for name, _ in wave_log.WAVE_LOG_COLUMNS),
    )
    assert len(stored) == 1
    assert stored[0]["run_id"] == "run-auto"
    assert stored[0]["wave_started_at"] == datetime(2026, 4, 19, 10, 0, 0)
