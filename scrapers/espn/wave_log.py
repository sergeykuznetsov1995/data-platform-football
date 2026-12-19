"""Wave log of the current-data waves in ``iceberg.ops`` (#1505, #2730).

One row per tournament per wave (``run_id, wave_started_at, wave_finished_at,
slug, season_year, state, matches, first_error``) plus one row for the wave
itself (``slug = WAVE_ROW``: state and reason of the wave, all its matches).
``wave_summary`` writes it before it decides that the wave is red, so a red
wave leaves its trace too.  Read by the red-tournament alert of
``deploy/espn/espn_stall_watch.py`` and by the p95 wave duration of the
morning report (``criterion.WAVE_DURATION_SQL``).
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping, Sequence

import pyarrow as pa

from scrapers.base.pyiceberg_writer import WriteSpec

from .journal import OPS_DATABASE, _execute, _literal, sql_columns_to_arrow_schema
from .trino_manager import ensure_pyiceberg_table, extract_pyiceberg_writer

WAVE_LOG_SCHEMA = "iceberg.ops"
WAVE_LOG_TABLE_NAME = "espn_wave_tournament_v1"
WAVE_LOG_TABLE = f"{WAVE_LOG_SCHEMA}.{WAVE_LOG_TABLE_NAME}"
WAVE_LOG_COLUMNS = (
    ("run_id", "varchar"),
    ("wave_started_at", "timestamp(6)"),
    ("wave_finished_at", "timestamp(6)"),
    ("slug", "varchar"),
    ("season_year", "integer"),
    ("state", "varchar"),
    ("matches", "integer"),
    ("first_error", "varchar"),
)
WAVE_LOG_ARROW_SCHEMA = sql_columns_to_arrow_schema(WAVE_LOG_COLUMNS)
# The row of the wave itself; tournament rows carry their slug.
WAVE_ROW = "(wave)"


def _ensure_day_transform_pyarrow_fallback() -> None:
    """Provide pure-PyArrow DayTransform fallback when optional pyiceberg_core is absent."""
    from pyiceberg.exceptions import NotInstalledError
    from pyiceberg.transforms import DayTransform, _pyiceberg_transform_wrapper

    if getattr(DayTransform, "_espn_pyarrow_fallback_installed", False):
        return
    orig = DayTransform.pyarrow_transform

    def _safe_pyarrow_transform(self, source):
        try:
            return orig(self, source)
        except NotInstalledError:
            scalar_fn = self.transform(source)
            return _pyiceberg_transform_wrapper(
                lambda arr: pa.array(
                    [scalar_fn(v) for v in arr.to_pylist()], type=pa.int32()
                ),
                expected_type=pa.int32(),
            )

    DayTransform.pyarrow_transform = _safe_pyarrow_transform  # type: ignore[method-assign]
    DayTransform._espn_pyarrow_fallback_installed = True  # type: ignore[attr-defined]


def ensure_wave_log_table(conn) -> None:
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        _ensure_day_transform_pyarrow_fallback()
        ensure_pyiceberg_table(
            pywriter,
            OPS_DATABASE,
            WAVE_LOG_TABLE_NAME,
            WAVE_LOG_ARROW_SCHEMA,
            day_partition_col="wave_started_at",
        )
        return

    _execute(conn, f"CREATE SCHEMA IF NOT EXISTS {WAVE_LOG_SCHEMA}")
    columns = ", ".join(f"{name} {sql_type}" for name, sql_type in WAVE_LOG_COLUMNS)
    _execute(
        conn,
        f"CREATE TABLE IF NOT EXISTS {WAVE_LOG_TABLE} ({columns}) "
        "WITH (partitioning = ARRAY['day(wave_started_at)'])",
    )


def wave_log_rows(
    outcomes: Sequence[Mapping[str, Any]],
    failed: Sequence[str],
    summary,
    *,
    run_id: str,
    started_at: datetime | None,
    finished_at: datetime,
    window: str | None = None,
) -> list[dict[str, Any]]:
    """Rows of one wave: the wave row, then a row per tournament.

    ``failed`` names mapped tasks that ended without an outcome; they are red
    rows under their task name (no slug is known for them).  ``summary`` is
    the ``wave.WaveSummary`` of the same outcomes.  ``window`` (a manual
    catch-up run, #1508) is written into the wave row after its reason.
    """

    base = {
        "run_id": run_id,
        "wave_started_at": started_at or finished_at,
        "wave_finished_at": finished_at,
    }
    rows = [
        {
            **base,
            "slug": WAVE_ROW,
            "season_year": None,
            "state": "red" if summary.red else "green",
            "matches": sum(int(item.get("matches") or 0) for item in outcomes),
            "first_error": "; ".join(item for item in (summary.reason, window) if item)
            or None,
        }
    ]
    rows.extend(
        {
            **base,
            "slug": item["slug"],
            "season_year": item.get("season_year"),
            "state": item["state"],
            "matches": int(item.get("matches") or 0),
            "first_error": item.get("first_error"),
        }
        for item in outcomes
    )
    rows.extend(
        {
            **base,
            "slug": name,
            "season_year": None,
            "state": "red",
            "matches": 0,
            "first_error": "task ended without an outcome",
        }
        for name in failed
    )
    return rows


def write_wave_log(conn, rows: Sequence[Mapping[str, Any]]) -> int:
    if not rows:
        return 0
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        from pyiceberg.exceptions import NoSuchTableError

        _ensure_day_transform_pyarrow_fallback()
        spec = WriteSpec(
            database=OPS_DATABASE,
            table=WAVE_LOG_TABLE_NAME,
            mode="append",
            natural_key=(),
            scope_filter={},
            source="espn",
        )
        try:
            pywriter.commit_batch(rows, spec)
        except NoSuchTableError:
            ensure_wave_log_table(pywriter)
            pywriter.commit_batch(rows, spec)
        return len(rows)

    names = ", ".join(name for name, _ in WAVE_LOG_COLUMNS)
    values = ", ".join(
        "("
        + ", ".join(_literal(row.get(name), sql_type) for name, sql_type in WAVE_LOG_COLUMNS)
        + ")"
        for row in rows
    )
    _execute(conn, f"INSERT INTO {WAVE_LOG_TABLE} ({names}) VALUES {values}")
    return len(rows)


__all__ = [
    "WAVE_LOG_ARROW_SCHEMA",
    "WAVE_LOG_COLUMNS",
    "WAVE_LOG_TABLE",
    "WAVE_LOG_TABLE_NAME",
    "WAVE_ROW",
    "ensure_wave_log_table",
    "wave_log_rows",
    "write_wave_log",
]
