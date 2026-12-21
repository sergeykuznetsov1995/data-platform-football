"""History lane of the ESPN contour: past seasons on what the live lane leaves (#1509).

The queue is the table ``iceberg.ops.espn_history_queue_v1``, one row per
(slug, season_year, season_type); Airflow's task map never holds it.  A
run walks it in four steps, all requests through the ``history`` lane of the
gate (``TransportGate(lane="history")``):

1. inventory — ``leagues/{slug}/seasons`` once per slug: an inventory row
   (``season_year = 0``) and one season row (``season_type = 0``) per past
   season.  Past = ``year < current_season_year`` of the registry, plus an
   explicitly allowed ``year == current_season_year`` whose core season is
   already closed (#2190); an active current season stays with the live lane.
   seasons that started in the last ``HISTORY_YEARS`` years (ten seasons of a
   league, the editions of ten years of a national-team tournament).  The
   scope file ``configs/espn/history_scope.json`` narrows it: a non-empty
   ``allow`` is the exact list of (slug, year); an empty one means every
   ``Denominator.targets()`` slug.  The queue follows the file: a widened
   scope inventories what it lacks, rows outside the scope wait;
2. season — ``seasons/{year}``: window (label ``year`` from core) and types;
   the season row becomes one row per type (or ``empty`` without types);
3. type — ``types/{t}/events`` over every page (``limit=100``) -> event ids;
4. Summary by id: the schedule row comes from its ``header``
   (``schedule_row_from_header``), no scoreboard.

States: ``pending -> listed -> done | red | empty``.  The publication unit is a
batch of at most ``BATCH_MATCHES`` matches of one (slug, season, type), the
failure unit is the match: a Summary that fails is counted, the type row ends
``red`` and is tried once more by a later run (``MAX_ATTEMPTS``), then stays
red.  A match already in bronze with its Summary is never downloaded again, so
an interrupted run continues where it stopped.

Cache (plan decision 4): a season closed more than ``CLOSED_AFTER`` ago
reads its season, lists and Summaries with a terminal status from the raw
store (a pre-match body the live lane stored is downloaded again); an open
season reads everything fresh.  A repeat of a closed season makes 0 network
requests.  A match whose Summary is still not terminal is written (its row
keeps its place) but counts as failed: the type row is red, not done.

Duplicates: inside a season an event listed by two types is written once
(the first type); across tournaments one SELECT per batch finds the event ids
bronze already holds under another (slug, season): the new row gets
``duplicate_of`` of that owner (``editions`` rule: whoever was written
first) — unless the new one is a main competition and the stored one a
``_qual`` slug: then the stored rows become duplicates of the new batch
(main before ``_qual``).

Never ahead of the live lane: the gate gives ``history`` only what the live
share leaves and freezes it first on 403/429 — ``LaneClosed`` ends the run
cleanly; before every batch the live debt (``history_report.LIVE_DEBT_SQL``)
is checked and any debt ends the run until the next one; the stop file
(``history_stopped``) and the time budget are checked before every batch and
between matches.  Each run appends a run row (``slug = '(run)'``, state = why
it ended, matches written) that the morning report reads.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import sys
import time
import threading
from typing import Any, Callable, Iterable, Sequence

from scrapers.base.pyiceberg_writer import WriteSpec

from . import urls
from .bronze_rows import MatchPayload
from .bronze_schema import BRONZE_DATABASE, MATCH_TABLE, PARTITION_SPEC, TABLES
from .bronze_writer import (
    FULL_NATURAL_KEYS,
    TournamentBatch,
    write_ready_batches,
    write_tournament_batch,
)
from .deep_store import client_state_dir, edition_lock
from .core_lists import CoreSeason, collect_refs, event_ids as core_event_ids, parse_season
from .denominator import Denominator
from .editions import EditionState
from .history_report import render_live_debt_sql, render_live_debt_where
from .journal import (
    JOURNAL_SCHEMA,
    OPS_DATABASE,
    _execute,
    _literal,
    flush_journal,
    journal_rows,
    ops_table_exists,
    sql_columns_to_arrow_schema,
)
from .models import Competition, Edition, SeasonType
from .parser_common import EspnParseError
from .raw_store import RawStoreError
from .schedule_parser import STATUS_MAP, schedule_row_from_header
from .summary_parser import parse_summary
from .transport_contracts import AllOriginsBlocked, InvalidJsonError, LaneClosed
from .trino_manager import (
    ensure_pyiceberg_table,
    extract_pyiceberg_writer,
    scan_pyiceberg_rows,
)
from .parallel import WORKERS, bounded_fetch, interruptible_sleep, protected
from .pace_store import PaceStore
from .wave import (
    _MATCH_COLUMNS,
    _STATUS_ERRORS,
    BronzeMatch,
    _fetch,
    _raw_ref,
    build_competition,
    is_live_debt_match_row,
    live_debt_bounds,
)

logger = logging.getLogger(__name__)

QUEUE_TABLE_NAME = "espn_history_queue_v1"
QUEUE_TABLE = f"{JOURNAL_SCHEMA}.{QUEUE_TABLE_NAME}"
QUEUE_COLUMNS = (
    ("slug", "varchar"),
    ("season_year", "integer"),
    ("season_type", "integer"),
    ("state", "varchar"),
    ("matches", "integer"),
    ("done", "integer"),
    ("failed", "integer"),
    ("attempts", "integer"),
    ("last_error", "varchar"),
    ("updated_at", "timestamp(6)"),
    ("run_id", "varchar"),
)
QUEUE_ARROW_SCHEMA = sql_columns_to_arrow_schema(QUEUE_COLUMNS)
# ``season_year`` of a slug's inventory row; ``season_type`` of a season whose
# types are not read yet; ``slug`` of the row each run appends.
INVENTORY = 0
SEASON = 0
# ``season_type`` of the inventory row made for an empty ``allow`` (every past
# season of the slug); a non-empty ``allow`` inventories under ``SEASON``.
ALL_SEASONS = 1
RUN_ROW = "(run)"
PENDING, LISTED, DONE, RED, EMPTY = "pending", "listed", "done", "red", "empty"
# Why a run ended (state of its run row).
IDLE, BUDGET, LIVE_DEBT, LANE_CLOSED, STOPPED, ERROR = (
    "idle",
    "budget",
    "live_debt",
    "lane_closed",
    "stopped",
    "error",
)
HISTORY_YEARS = 10
LIST_LIMIT = 100
# #2142 / #2582: a batch is written after the fetch, even past the budget.
# PyIceberg removes Trino's 850KB SQL ceiling, so 160 matches (and up to 10
# small cup editions coalesced per flush) amortize Iceberg snapshot overhead
# while keeping writes well inside the 6-min gap between BUDGET (12 min) and
# TASK_TIMEOUT (18 min).
BATCH_MATCHES = 160
MAX_BUFFERED_EDITIONS = 10
# Match TrinoBudget's 60 s per-table scan interval (#2130) when checking live_debt
# back-to-back across run start / season expand / type start; between batches we
# still force a fresh check.
LIVE_DEBT_REFRESH_INTERVAL = timedelta(seconds=60)
# Flush journal/attempts mid-run only once this many entries accumulate;
# _finish() always flushes everything remaining once at run end.
_MID_RUN_JOURNAL_THRESHOLD = 500
MAX_ATTEMPTS = 2
CLOSED_AFTER = timedelta(days=7)
DEFAULT_SCOPE_PATH = (
    Path(__file__).resolve().parents[2] / "configs" / "espn" / "history_scope.json"
)
_SEASON_REF_RE = re.compile(r"/seasons/(\d+)(?:[/?#]|$)")


# ------------------------------------------------------------------ scope


def load_scope(path: Path | None = None) -> tuple[tuple[str, int], ...]:
    """``allow`` of the scope file: ``(slug, year)`` pairs; empty = all targets."""

    data = json.loads(Path(path or DEFAULT_SCOPE_PATH).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or set(data) not in ({"allow"}, {"allow", "excluded"}) or not isinstance(
        data["allow"], list
    ):
        raise ValueError("history scope must be {\"allow\": [[slug, year], ...]}")
    pairs = []
    for item in data["allow"]:
        if (
            not isinstance(item, list)
            or len(item) != 2
            or not isinstance(item[0], str)
            or type(item[1]) is not int
        ):
            raise ValueError(f"history scope item {item!r} is not [slug, year]")
        pairs.append((item[0], item[1]))
    if len(set(pairs)) != len(pairs):
        raise ValueError("history scope repeats a season")
    excluded = data.get("excluded", [])
    if not isinstance(excluded, list):
        raise ValueError("history excluded must be a list of [slug, year, reason]")
    omitted = set()
    for item in excluded:
        if (not isinstance(item, list) or len(item) != 3
                or not isinstance(item[0], str) or type(item[1]) is not int
                or not isinstance(item[2], str) or not item[2].strip()
                or tuple(item[:2]) not in pairs or tuple(item[:2]) in omitted):
            raise ValueError("history exclusion needs a unique allowed pair and reason")
        omitted.add(tuple(item[:2]))
    if omitted and len(omitted) == len(pairs):
        raise ValueError("history exclusions cannot empty the scope")
    return tuple(pair for pair in pairs if pair not in omitted)


def history_years(listed: Iterable[int], current: int) -> tuple[int, ...]:
    """Past seasons that started in the last ``HISTORY_YEARS`` years, newest first."""

    return tuple(
        sorted(
            {year for year in listed if current - HISTORY_YEARS <= year < current},
            reverse=True,
        )
    )


def default_stop_file() -> Path:
    return Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow")) / "state" / "espn" / "history.off"


def history_stopped(path: Path | None) -> bool:
    """The stop file: while it exists the history lane does nothing."""

    return path is not None and Path(path).exists()


# ------------------------------------------------------------------ queue


@dataclass(frozen=True, slots=True)
class QueueRow:
    slug: str
    season_year: int
    season_type: int
    state: str
    matches: int = 0
    done: int = 0
    failed: int = 0
    attempts: int = 0
    last_error: str | None = None
    updated_at: datetime | None = None
    run_id: str | None = None

    @property
    def key(self) -> tuple[str, int, int]:
        return (self.slug, self.season_year, self.season_type)


def _query(conn, sql: str) -> list:
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        return cursor.fetchall()
    finally:
        cursor.close()


def _queue_row_to_dict(row: QueueRow) -> dict[str, Any]:
    return {name: getattr(row, name) for name, _ in QUEUE_COLUMNS}


def ensure_queue_table(conn) -> None:
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        ensure_pyiceberg_table(
            pywriter, OPS_DATABASE, QUEUE_TABLE_NAME, QUEUE_ARROW_SCHEMA
        )
        return
    if ops_table_exists(conn, QUEUE_TABLE_NAME):
        return
    _execute(conn, f"CREATE SCHEMA IF NOT EXISTS {JOURNAL_SCHEMA}")
    columns = ", ".join(f"{name} {sql_type}" for name, sql_type in QUEUE_COLUMNS)
    _execute(conn, f"CREATE TABLE IF NOT EXISTS {QUEUE_TABLE} ({columns})")


def load_queue(conn) -> dict[tuple[str, int, int], QueueRow]:
    col_names = [name for name, _ in QUEUE_COLUMNS]
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        records = scan_pyiceberg_rows(
            pywriter,
            OPS_DATABASE,
            QUEUE_TABLE_NAME,
            columns=col_names,
            missing_ok=True,
        )
        rows = [
            tuple(rec[name] for name in col_names)
            for rec in records
            if rec.get("slug") != RUN_ROW
        ]
    else:
        names = ", ".join(col_names)
        rows = _query(conn, f"SELECT {names} FROM {QUEUE_TABLE} WHERE slug <> '{RUN_ROW}'")
    queue = {}
    for values in rows:
        row = QueueRow(*values)
        row = replace(
            row,
            season_year=int(row.season_year),
            season_type=int(row.season_type),
            matches=int(row.matches or 0),
            done=int(row.done or 0),
            failed=int(row.failed or 0),
            attempts=int(row.attempts or 0),
        )
        queue[row.key] = row
    return queue


def _values(rows: Sequence[QueueRow]) -> str:
    return ", ".join(
        "("
        + ", ".join(
            _literal(getattr(row, name), sql_type) for name, sql_type in QUEUE_COLUMNS
        )
        + ")"
        for row in rows
    )


def _where(keys: Iterable[tuple[str, int, int]]) -> str:
    return " OR ".join(
        f"(slug = {_literal(slug, 'varchar')} AND season_year = {int(year)} "
        f"AND season_type = {int(kind)})"
        for slug, year, kind in keys
    )


def _merge_literal(value: Any, sql_type: str) -> str:
    if value is None:
        return f"CAST(NULL AS {sql_type})"
    return _literal(value, sql_type)


def save_rows(conn, rows: Sequence[QueueRow], drop: Iterable[tuple[str, int, int]] = ()) -> None:
    """Atomically upsert ``rows`` and delete ``drop`` keys."""
    row_by_key: dict[tuple[str, int, int], QueueRow] = {}
    for row in rows:
        row_by_key[row.key] = row
    drop_only = [key for key in dict.fromkeys(drop) if key not in row_by_key]
    if not row_by_key and not drop_only:
        return

    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        from pyiceberg.exceptions import NoSuchTableError

        if any(key[0] == RUN_ROW for key in (*row_by_key, *drop_only)):
            raise ValueError("save_rows must not target RUN_ROW; use append_run_row")
        ensure_queue_table(pywriter)
        col_names = [name for name, _ in QUEUE_COLUMNS]
        affected_slugs = sorted({key[0] for key in (*row_by_key, *drop_only)})
        upserts_by_slug: dict[str, list[dict[str, Any]]] = {}
        drops_by_slug: dict[str, set[tuple[str, int, int]]] = {}
        for slug in affected_slugs:
            upserts_by_slug[slug] = [
                _queue_row_to_dict(item)
                for key, item in row_by_key.items()
                if key[0] == slug
            ]
            drops_by_slug[slug] = {
                (key[0], int(key[1]), int(key[2]))
                for key in drop_only
                if key[0] == slug
            }
        upsert_only_scopes = [
            ({"slug": slug}, upserts_by_slug[slug])
            for slug in affected_slugs
            if not drops_by_slug[slug]
        ]
        if len(upsert_only_scopes) > 1:
            try:
                pywriter.commit_upsert_scopes(
                    upsert_only_scopes,
                    database=OPS_DATABASE,
                    table=QUEUE_TABLE_NAME,
                    natural_key=("slug", "season_year", "season_type"),
                    source="espn",
                    dedup_policy="keep_last",
                )
            except NoSuchTableError:
                ensure_queue_table(pywriter)
                pywriter.commit_upsert_scopes(
                    upsert_only_scopes,
                    database=OPS_DATABASE,
                    table=QUEUE_TABLE_NAME,
                    natural_key=("slug", "season_year", "season_type"),
                    source="espn",
                    dedup_policy="keep_last",
                )
            remaining_slugs = [slug for slug in affected_slugs if drops_by_slug[slug]]
        else:
            remaining_slugs = affected_slugs

        for slug in remaining_slugs:
            slug_upserts = upserts_by_slug[slug]
            slug_drops = drops_by_slug[slug]
            if not slug_drops:
                spec = WriteSpec(
                    database=OPS_DATABASE,
                    table=QUEUE_TABLE_NAME,
                    mode="upsert_scope",
                    natural_key=("slug", "season_year", "season_type"),
                    scope_filter={"slug": slug},
                    source="espn",
                    dedup_policy="keep_last",
                )
                try:
                    pywriter.commit_batch(slug_upserts, spec)
                except NoSuchTableError:
                    ensure_queue_table(pywriter)
                    pywriter.commit_batch(slug_upserts, spec)
            else:
                existing = scan_pyiceberg_rows(
                    pywriter,
                    OPS_DATABASE,
                    QUEUE_TABLE_NAME,
                    columns=col_names,
                    scope_filter={"slug": slug},
                    missing_ok=True,
                )
                upsert_keys = {
                    (r["slug"], int(r["season_year"]), int(r["season_type"]))
                    for r in slug_upserts
                }
                kept = [
                    rec
                    for rec in existing
                    if (
                        rec["slug"],
                        int(rec["season_year"]),
                        int(rec["season_type"]),
                    )
                    not in (slug_drops | upsert_keys)
                ]
                combined = kept + slug_upserts
                spec = WriteSpec(
                    database=OPS_DATABASE,
                    table=QUEUE_TABLE_NAME,
                    mode="replace_scope",
                    natural_key=("slug", "season_year", "season_type"),
                    scope_filter={"slug": slug},
                    source="espn",
                    min_replace_ratio=1e-9,
                    allow_empty_replace=len(combined) == 0,
                    dedup_policy="keep_last",
                )
                pywriter.commit_batch(combined, spec)
        return

    if not row_by_key:
        _execute(conn, f"DELETE FROM {QUEUE_TABLE} WHERE {_where(drop_only)}")
        return

    col_names = [name for name, _ in QUEUE_COLUMNS]
    names = ", ".join(col_names)
    non_key = col_names[3:]
    updates = ", ".join(f"{name} = s.{name}" for name in non_key)
    inserts = ", ".join(f"s.{name}" for name in col_names)
    on_clause = (
        "t.slug = s.slug AND t.season_year = s.season_year "
        "AND t.season_type = s.season_type"
    )
    if not drop_only:
        values = ", ".join(
            "("
            + ", ".join(
                _merge_literal(getattr(row, name), sql_type)
                for name, sql_type in QUEUE_COLUMNS
            )
            + ")"
            for row in row_by_key.values()
        )
        sql = (
            f"MERGE INTO {QUEUE_TABLE} AS t USING (VALUES {values}) AS s ({names}) "
            f"ON {on_clause} "
            f"WHEN MATCHED THEN UPDATE SET {updates} "
            f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({inserts})"
        )
    else:
        tuples = []
        for slug, year, kind in drop_only:
            vals = [
                "TRUE",
                _merge_literal(slug, "varchar"),
                _merge_literal(int(year), "integer"),
                _merge_literal(int(kind), "integer"),
                *(f"CAST(NULL AS {sql_type})" for _, sql_type in QUEUE_COLUMNS[3:]),
            ]
            tuples.append("(" + ", ".join(vals) + ")")
        for row in row_by_key.values():
            vals = [
                "FALSE",
                *(
                    _merge_literal(getattr(row, name), sql_type)
                    for name, sql_type in QUEUE_COLUMNS
                ),
            ]
            tuples.append("(" + ", ".join(vals) + ")")
        sql = (
            f"MERGE INTO {QUEUE_TABLE} AS t USING (VALUES {', '.join(tuples)}) "
            f"AS s (_delete_marker, {names}) ON {on_clause} "
            "WHEN MATCHED AND s._delete_marker THEN DELETE "
            f"WHEN MATCHED THEN UPDATE SET {updates} "
            f"WHEN NOT MATCHED AND NOT s._delete_marker THEN INSERT ({names}) VALUES ({inserts})"
        )
    _execute(conn, sql)


def append_run_row(conn, row: QueueRow) -> None:
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        from pyiceberg.exceptions import NoSuchTableError

        spec = WriteSpec(
            database=OPS_DATABASE,
            table=QUEUE_TABLE_NAME,
            mode="append",
            natural_key=(),
            scope_filter={},
            source="espn",
        )
        payload = [_queue_row_to_dict(row)]
        try:
            pywriter.commit_batch(payload, spec)
        except NoSuchTableError:
            ensure_queue_table(pywriter)
            pywriter.commit_batch(payload, spec)
        return
    names = ", ".join(name for name, _ in QUEUE_COLUMNS)
    _execute(conn, f"INSERT INTO {QUEUE_TABLE} ({names}) VALUES {_values([row])}")


# ------------------------------------------------------------------ bronze

_MATCH = f"iceberg.{BRONZE_DATABASE}.{MATCH_TABLE}"
_DEBT_COLUMNS = (
    "duplicate_of",
    "competition_slug",
    "kickoff",
    "first_published_at",
    "disposition",
    "terminal_nonplayed",
    "status",
    "status_checked_at",
)


def live_debt(trino, live_targets: Iterable[str], now: datetime) -> int:
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, GreaterThan, IsNull, LessThan

        target_set, since_naive, until_naive = live_debt_bounds(live_targets, now)
        expr = And(
            GreaterThan("kickoff", since_naive),
            LessThan("kickoff", until_naive),
            IsNull("first_published_at"),
            IsNull("duplicate_of"),
        )
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=_DEBT_COLUMNS,
            row_filter_expr=expr,
            missing_ok=False,
        )
        return sum(
            1
            for rec in records
            if is_live_debt_match_row(rec, target_set, since_naive, until_naive)
        )

    rows = trino.execute_query(render_live_debt_sql(live_targets, now))
    return int(rows[0][0]) if rows else 0


def _is_qual(slug: str) -> bool:
    return slug.endswith("_qual")


def duplicate_owners(
    trino, slug: str, year: int, event_ids: Sequence[int]
) -> tuple[dict[int, str], dict[tuple[str, int], list[int]]]:
    """Owners of the batch ids stored under another (slug, season).

    Returns ``event_id -> "<slug>:<year>"`` for the ids this batch writes as
    duplicates, and ``(slug, year) -> ids`` of stored ``_qual`` rows that the
    batch (a main competition) takes over: they become its duplicates.
    """

    ids = sorted({int(event_id) for event_id in event_ids})
    if not ids:
        return {}, {}
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, In, IsNull

        expr = And(In("event_id", ids), IsNull("duplicate_of"))
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=("event_id", "competition_slug", "season_year", "duplicate_of"),
            row_filter_expr=expr,
            missing_ok=True,
        )
        rows = [
            (rec["event_id"], rec["competition_slug"], rec["season_year"])
            for rec in records
            if rec.get("duplicate_of") is None
            and (rec.get("competition_slug"), int(rec["season_year"])) != (slug, int(year))
        ]
    else:
        rows = trino.execute_query(
            f"SELECT event_id, competition_slug, season_year FROM {_MATCH} "
            "WHERE duplicate_of IS NULL AND event_id IN ("
            + ", ".join(str(event_id) for event_id in ids)
            + ") AND NOT (competition_slug = ? AND season_year = ?)",
            (slug, int(year)),
        )
    owners: dict[int, str] = {}
    retake: dict[tuple[str, int], list[int]] = {}
    for event_id, other_slug, other_year in rows:
        if not _is_qual(slug) and _is_qual(other_slug):
            retake.setdefault((other_slug, int(other_year)), []).append(int(event_id))
        else:
            owners.setdefault(int(event_id), f"{other_slug}:{int(other_year)}")
    for event_id in owners:
        for ids_of in retake.values():
            if event_id in ids_of:
                ids_of.remove(event_id)
    return owners, {key: value for key, value in retake.items() if value}


def mark_duplicates(
    trino,
    owner: str,
    slug: str,
    year: int,
    event_ids: Sequence[int],
    *,
    state_dir=None,
) -> None:
    """``duplicate_of = owner`` on stored match rows (children carry no such column)."""
    ids = sorted({int(event_id) for event_id in event_ids})
    if not ids:
        return
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo, In

        with edition_lock(slug, int(year), state_dir):
            expr = And(
                EqualTo("competition_slug", slug),
                EqualTo("season_year", int(year)),
                In("event_id", ids),
            )
            existing = scan_pyiceberg_rows(
                pywriter,
                BRONZE_DATABASE,
                MATCH_TABLE,
                columns=TABLES[MATCH_TABLE].names,
                row_filter_expr=expr,
                missing_ok=True,
            )
            if not existing:
                return
            for rec in existing:
                rec["duplicate_of"] = owner
            ensure_pyiceberg_table(
                pywriter,
                BRONZE_DATABASE,
                MATCH_TABLE,
                TABLES[MATCH_TABLE],
                partition_columns=tuple(col for col, _ in PARTITION_SPEC),
            )
            pywriter.commit_batch(
                existing,
                WriteSpec(
                    database=BRONZE_DATABASE,
                    table=MATCH_TABLE,
                    mode="upsert_scope",
                    natural_key=FULL_NATURAL_KEYS[MATCH_TABLE],
                    scope_filter={"competition_slug": slug, "season_year": int(year)},
                    source="espn",
                    dedup_policy="keep_last",
                ),
            )
        return

    trino.execute_query(
        f"UPDATE {_MATCH} SET duplicate_of = ? WHERE competition_slug = ? AND season_year = ? "
        "AND event_id IN (" + ", ".join(str(event_id) for event_id in ids) + ")",
        (owner, slug, int(year)),
    )


def _build_type_match_state_query(
    live_targets: Iterable[str],
    now: datetime,
    slug: str,
    year: int,
    event_ids: Sequence[int],
) -> tuple[str, tuple[Any, ...]]:
    """Build one single-scan ``espn_match`` query for live debt, stored rows, and duplicates."""
    ids = sorted({int(event_id) for event_id in event_ids})
    id_list = ", ".join(str(event_id) for event_id in ids)
    cols = ", ".join(_MATCH_COLUMNS)
    prefixed = ", ".join(f"relevant.{name}" for name in _MATCH_COLUMNS)
    debt_where = render_live_debt_where(live_targets, now)
    rel_pred = (
        f"event_id IN ({id_list}) "
        "AND ((competition_slug = ? AND season_year = ?) OR duplicate_of IS NULL)"
    )
    sql = (
        f"WITH scanned AS ("
        f"SELECT {cols}, "
        f"CASE WHEN ({debt_where}) THEN 1 ELSE 0 END AS is_debt, "
        f"CASE WHEN {rel_pred} THEN 1 ELSE 0 END AS is_relevant "
        f"FROM {_MATCH} "
        f"WHERE ({debt_where}) OR ({rel_pred})"
        f"), "
        "debt AS (SELECT coalesce(sum(is_debt), 0) AS debt FROM scanned), "
        f"relevant AS (SELECT {cols} FROM scanned WHERE is_relevant = 1) "
        f"SELECT debt.debt, {prefixed} FROM debt LEFT JOIN relevant ON true"
    )
    return sql, (slug, int(year), slug, int(year))


def _load_type_match_state(
    trino,
    live_targets: Iterable[str],
    now: datetime,
    slug: str,
    year: int,
    event_ids: Sequence[int],
) -> tuple[int, dict[int, BronzeMatch], dict[int, str], dict[tuple[str, int], list[int]]]:
    """Read live debt, stored matches of ``(slug, year)``, and cross-edition duplicates in 1 scan."""
    ids = sorted({int(event_id) for event_id in event_ids})
    if not ids:
        return live_debt(trino, live_targets, now), {}, {}, {}

    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo, GreaterThan, In, IsNull, LessThan, Or

        target_set, since_naive, until_naive = live_debt_bounds(live_targets, now)
        debt_expr = And(
            GreaterThan("kickoff", since_naive),
            LessThan("kickoff", until_naive),
            IsNull("first_published_at"),
            IsNull("duplicate_of"),
        )
        edition_expr = And(
            EqualTo("competition_slug", slug),
            EqualTo("season_year", int(year)),
            In("event_id", ids),
        )
        dup_expr = And(In("event_id", ids), IsNull("duplicate_of"))
        expr = Or(Or(debt_expr, edition_expr), dup_expr)
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=_MATCH_COLUMNS,
            row_filter_expr=expr,
            missing_ok=False,
        )
        id_set = set(ids)
        target_key = (slug, int(year))
        debt = 0
        stored: dict[int, BronzeMatch] = {}
        owners: dict[int, str] = {}
        retake: dict[tuple[str, int], list[int]] = {}
        for rec in records:
            if is_live_debt_match_row(rec, target_set, since_naive, until_naive):
                debt += 1
            eid = int(rec["event_id"])
            if eid not in id_set:
                continue
            other_slug = rec["competition_slug"]
            other_year = int(rec["season_year"])
            if (other_slug, other_year) == target_key:
                match = BronzeMatch.from_row([rec[col] for col in _MATCH_COLUMNS])
                stored[match.event_id] = match
            elif rec.get("duplicate_of") is None:
                if not _is_qual(slug) and _is_qual(other_slug):
                    retake.setdefault((other_slug, other_year), []).append(eid)
                else:
                    owners.setdefault(eid, f"{other_slug}:{other_year}")
        for event_id in owners:
            for ids_of in retake.values():
                if event_id in ids_of:
                    ids_of.remove(event_id)
        return debt, stored, owners, {key: value for key, value in retake.items() if value}

    sql, params = _build_type_match_state_query(live_targets, now, slug, year, ids)
    rows = trino.execute_query(sql, params)
    if not rows or rows[0][0] is None:
        raise _Stop(LIVE_DEBT, "unknown live state")
    debt = int(rows[0][0])
    stored = {}
    owners = {}
    retake = {}
    target_key = (slug, int(year))
    for row in rows:
        if row[1] is None:
            continue
        other_slug, other_year, event_id = row[1], int(row[2]), int(row[3])
        if (other_slug, other_year) == target_key:
            match = BronzeMatch.from_row(row[1:])
            stored[match.event_id] = match
        elif not _is_qual(slug) and _is_qual(other_slug):
            retake.setdefault((other_slug, other_year), []).append(event_id)
        else:
            owners.setdefault(event_id, f"{other_slug}:{other_year}")
    for event_id in owners:
        for ids_of in retake.values():
            if event_id in ids_of:
                ids_of.remove(event_id)
    return debt, stored, owners, {key: value for key, value in retake.items() if value}


def _collected(known: BronzeMatch | None) -> bool:
    return known is not None and (known.summary_captured or known.terminal_nonplayed)


# ------------------------------------------------------------------ runner


@dataclass(frozen=True, slots=True)
class HistoryRun:
    reason: str
    matches: int
    failed: int
    batches: int
    detail: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "reason": self.reason,
            "matches": self.matches,
            "failed": self.failed,
            "batches": self.batches,
            "detail": self.detail,
        }


class _Stop(Exception):
    def __init__(self, reason: str, detail: str | None = None) -> None:
        super().__init__(detail or reason)
        self.reason = reason
        self.detail = detail


@dataclass(frozen=True, slots=True)
class _Season:
    core: CoreSeason
    types: tuple[SeasonType, ...]
    closed: bool


def _header_status(data: Any) -> str | None:
    try:
        return data["header"]["competitions"][0]["status"]["type"]["name"]
    except (KeyError, IndexError, TypeError):
        return None


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _pending_journal_count(runner) -> int:
    ledger = getattr(runner.client, "ledger", ())
    count = len(ledger) - getattr(runner, "_journalled", 0)
    worker_journalled = getattr(runner, "_worker_journalled", {})
    for worker in getattr(runner, "_workers", ()):
        count += len(getattr(worker, "ledger", ())) - worker_journalled.get(id(worker), 0)
    return count


class _Runner:
    def __init__(
        self,
        *,
        client,
        trino,
        conn,
        denominator: Denominator,
        scope: Sequence[tuple[str, int]],
        run_id: str,
        task_id: str,
        deadline: datetime,
        stop_file: Path | None,
        now_fn: Callable[[], datetime],
        worker_client_factory=None,
        child_trino_factory=None,
        replace_frame=None,
    ) -> None:
        self.client = client
        self.trino = trino
        self.conn = conn
        self.denominator = denominator
        self.scope = tuple(scope)
        if hasattr(client, "attempt_journal"):
            client.run_id, client.task_id = run_id, task_id
        self.run_id = run_id
        self.task_id = task_id
        self.deadline = deadline
        self.stop_file = stop_file
        self.now_fn = now_fn
        self.live_targets = sorted(denominator.live_targets())
        self.matches = self.failed = self.batches = 0
        self._journalled = 0
        self.worker_client_factory = worker_client_factory
        self.child_trino_factory = child_trino_factory
        self.replace_frame = replace_frame
        self._workers = []
        self._worker_slots = {}
        self._worker_journalled = {}
        self._cancel = threading.Event()
        self._pace_store = (PaceStore(client.gate.state_path.with_name('pace.sqlite3'))
                            if hasattr(client, 'gate') else None)
        self._seasons: dict[tuple[str, int], _Season] = {}
        # Event ids of a season handled by an earlier type in this run.
        self._seen: dict[tuple[str, int], set[int]] = {}
        self._touched: set[tuple[str, int, int]] = set()
        self._last_debt_check: datetime | None = None
        self._use_write_buffer = extract_pyiceberg_writer(trino) is not None
        self._pending_payloads: dict[tuple[str, int], list[MatchPayload]] = {}
        self._pending_dup_owners: dict[tuple[str, int], dict[int, str]] = {}
        self._pending_dup_retake: dict[tuple[str, int], dict[tuple[str, int], list[int]]] = {}
        self._pending_queue_rows: dict[tuple[str, int, int], QueueRow] = {}
        self._pending_batch_started: float | None = None
        if hasattr(client, 'before_attempt'):
            client.before_attempt = self._worker_check
            client.sleep_fn = lambda seconds: interruptible_sleep(seconds, self._worker_check)
            client.gate.sleep_fn = client.sleep_fn

    # -------------------------------------------------------------- checks

    def _between(self) -> None:
        if history_stopped(self.stop_file):
            raise _Stop(STOPPED, f"stop file {self.stop_file}")
        if self.now_fn() >= self.deadline:
            raise _Stop(BUDGET)

    def _worker_check(self):
        self._between()
        if self._cancel.is_set():
            raise _Stop(STOPPED, 'batch interrupted')
        if hasattr(self.client, 'gate'):
            snapshot = self.client.gate.snapshot()
            if protected(snapshot, self.now_fn().timestamp()):
                raise LaneClosed('history protection active')

    def _worker_limit(self):
        if not hasattr(self.client, 'gate'):
            return 1
        return WORKERS[self.client.gate.snapshot()['step']]

    def _new_worker(self, slot):
        if slot in self._worker_slots:
            return self._worker_slots[slot]
        if self.worker_client_factory is not None:
            client = self.worker_client_factory(slot, self._worker_check)
        elif hasattr(self.client, 'worker'):
            client = self.client.worker(
                before_attempt=self._worker_check,
                sleep_fn=lambda seconds: interruptible_sleep(seconds, self._worker_check),
            )
        else:
            # Recorded-fixture clients have no parallel transport state.
            return self.client
        self._workers.append(client)
        self._worker_slots[slot] = client
        return client

    def _before_batch(self, *, force_debt: bool = False) -> None:
        self._between()
        now = self.now_fn()
        if (
            force_debt
            or self._last_debt_check is None
            or (now - self._last_debt_check) >= LIVE_DEBT_REFRESH_INTERVAL
        ):
            debt = live_debt(self.trino, self.live_targets, now)
            if debt:
                raise _Stop(LIVE_DEBT, f"{debt} live match(es) 14-72 h after kickoff unpublished")
            self._last_debt_check = self.now_fn()

    # -------------------------------------------------------------- helpers

    def _row(self, row: QueueRow, **changes) -> QueueRow:
        return replace(row, updated_at=self.now_fn(), run_id=self.run_id, **changes)

    def _save(self, queue, rows: Sequence[QueueRow], drop=()) -> None:
        save_rows(self.conn, rows, drop)
        for key in drop:
            queue.pop(key, None)
        for row in rows:
            queue[row.key] = row

    def flush_journal(self) -> None:
        if hasattr(self.client, "flush_attempts"):
            # Same lane as the measurement publisher: never queue behind its MERGE.
            self.client.flush_attempts(self.conn, blocking=False)
        pending = list(self.client.ledger[self._journalled :])
        client_end = self._journalled + len(pending)
        worker_ends: list[tuple[int, int]] = []
        for worker in self._workers:
            entries = worker.ledger
            offset = self._worker_journalled.get(id(worker), 0)
            chunk = entries[offset:]
            if chunk:
                pending.extend(chunk)
                worker_ends.append((id(worker), offset + len(chunk)))
        if pending:
            # #2582: combine client + every parallel worker into one journal INSERT
            # so trino_budget does not sleep 60 s per worker on espn_request_journal_v1.
            flush_journal(
                self.conn,
                journal_rows(pending, run_id=self.run_id, task_id=self.task_id),
            )
        self._journalled = client_end
        for worker_id, end in worker_ends:
            self._worker_journalled[worker_id] = end

    def _season(self, slug: str, year: int) -> _Season:
        key = (slug, year)
        if key not in self._seasons:
            request = urls.season(slug, year)
            result = _fetch(self.client, request, force_refresh=False)
            core, types = parse_season(result.json_data)
            today = self.now_fn().astimezone(timezone.utc).date()
            closed = core.end < today - CLOSED_AFTER
            if not closed and result.cache_hit:
                core, types = parse_season(
                    _fetch(self.client, request, force_refresh=True).json_data
                )
            if core.year != year:
                raise EspnParseError(f"{slug} season {year} answers year {core.year}")
            self._seasons[key] = _Season(core, types, closed)
        return self._seasons[key]

    def _type_ids(self, slug: str, year: int, type_id: int, closed: bool) -> tuple[int, ...]:
        return core_event_ids(
            collect_refs(
                lambda page: _fetch(
                    self.client,
                    urls.type_events(slug, year, type_id, page, limit=LIST_LIMIT),
                    force_refresh=not closed,
                ).body,
                f"{slug} {year} type {type_id} events",
            )
        )

    def _try_cached_season_and_ids(
        self, slug: str, year: int, type_id: int
    ) -> tuple[_Season, tuple[int, ...]] | None:
        """Load a closed season and its type event ids purely from raw cache (0 HTTP)."""
        if not hasattr(self.client, "replay_json"):
            return None
        key = (slug, year)
        season = self._seasons.get(key)
        if season is None:
            request = urls.season(slug, year)
            try:
                result = self.client.replay_json(request.url, request.endpoint, request.params)
                core, types = parse_season(result.json_data)
            except (RawStoreError, InvalidJsonError, EspnParseError):
                return None
            today = self.now_fn().astimezone(timezone.utc).date()
            if not (core.end < today - CLOSED_AFTER) or core.year != year:
                return None
            season = _Season(core, types, closed=True)
            self._seasons[key] = season
        elif not season.closed:
            return None
        try:
            refs = collect_refs(
                lambda page: self.client.replay_json(
                    *(
                        (req := urls.type_events(slug, year, type_id, page, limit=LIST_LIMIT)).url,
                        req.endpoint,
                        req.params,
                    )
                ).body,
                f"{slug} {year} type {type_id} events",
            )
            listed = core_event_ids(refs)
        except (RawStoreError, InvalidJsonError, EspnParseError):
            return None
        return season, listed

    def _summary(self, slug: str, event_id: int, closed: bool, client=None):
        """A closed season replays a stored Summary with a terminal status (a
        pre-match body of the live lane is read again); an open season always
        downloads it."""

        client = client or self.client
        request = urls.summary(slug, event_id)
        if not closed:
            return _fetch(client, request, force_refresh=True)
        try:
            result = client.replay_json(request.url, request.endpoint, request.params)
        except RawStoreError:
            return _fetch(client, request, force_refresh=True)
        status = STATUS_MAP.get(_header_status(result.json_data) or "")
        if status is not None and status.terminal:
            return result
        return _fetch(client, request, force_refresh=True)

    def _payload(
        self, event_id: int, competition: Competition, edition: Edition, closed: bool, client=None
    ) -> MatchPayload:
        result = self._summary(competition.slug, event_id, closed, client)
        schedule = schedule_row_from_header(
            result.body, competition=competition, edition=edition
        )
        if schedule.event_id != event_id:
            raise EspnParseError(f"Summary of {event_id} is event {schedule.event_id}")
        raw = _raw_ref(result)
        parsed = (
            parse_summary(result.body, competition=competition, edition=edition, event=schedule)
            if schedule.played_final
            else None
        )
        return MatchPayload(schedule, parsed, raw, status_checked_at=raw.fetched_at)

    def _write(
        self,
        slug: str,
        year: int,
        payloads: list[MatchPayload],
        *,
        dup_info: tuple[dict[int, str], dict[tuple[str, int], list[int]]] | None = None,
    ) -> None:
        batch_ids = [payload.schedule.event_id for payload in payloads]
        batch_id_set = set(batch_ids)
        if dup_info is None:
            owners, retake = duplicate_owners(self.trino, slug, year, batch_ids)
        else:
            all_owners, all_retake = dup_info
            owners = {eid: owner for eid, owner in all_owners.items() if eid in batch_id_set}
            retake = {
                key: filtered
                for key, ids in all_retake.items()
                if (filtered := [eid for eid in ids if eid in batch_id_set])
            }
        state_dir = client_state_dir(self.client)
        # Before the write: a failed write leaves the _qual rows pointing at an
        # owner the next run writes (its matches stay uncollected until then).
        for (other_slug, other_year), ids in sorted(retake.items()):
            mark_duplicates(
                self.trino,
                f"{slug}:{year}",
                other_slug,
                other_year,
                ids,
                state_dir=state_dir,
            )
        payloads = [
            replace(payload, schedule=replace(payload.schedule, duplicate_of=owners[eid]))
            if (eid := payload.schedule.event_id) in owners
            else payload
            for payload in payloads
        ]
        # Bronze rows never point at a raw body that is not written yet.
        self.client.flush()
        for worker in self._workers:
            worker.flush()
        write_started = time.monotonic()
        step = self.client.gate.snapshot()['step'] if hasattr(self.client, 'gate') else 0
        succeeded = False
        try:
            batch = TournamentBatch(slug, year, payloads)
            if self.child_trino_factory is not None or self.replace_frame is not None:
                write_ready_batches(
                    [batch],
                    trino=self.trino,
                    state_dir=state_dir,
                    child_trino_factory=self.child_trino_factory,
                    replace_frame=self.replace_frame,
                )
            else:
                write_tournament_batch(batch, trino=self.trino, state_dir=state_dir)
            succeeded = True
        finally:
            if self._pace_store is not None:
                self._pace_store.record(
                    'write', self.now_fn().timestamp(), run_id=self.run_id,
                    slug=slug, year=year, step=step, matches=len(payloads),
                    write_seconds=time.monotonic() - write_started,
                    batch_seconds=time.monotonic() - self._batch_started,
                    success=succeeded, isolated=False,
                )
        if _pending_journal_count(self) >= _MID_RUN_JOURNAL_THRESHOLD:
            self.flush_journal()
        self.matches += len(payloads)
        self.batches += 1

    def _buffer_size(self) -> int:
        return sum(len(items) for items in self._pending_payloads.values())

    def _buffer_payloads(
        self,
        slug: str,
        year: int,
        payloads: Sequence[MatchPayload],
        dup_info: tuple[dict[int, str], dict[tuple[str, int], list[int]]],
    ) -> None:
        key = (slug, year)
        bucket = self._pending_payloads.setdefault(key, [])
        seen_ids = {p.schedule.event_id for p in bucket}
        for payload in payloads:
            eid = payload.schedule.event_id
            if eid not in seen_ids:
                seen_ids.add(eid)
                bucket.append(payload)
        all_owners, all_retake = dup_info
        if all_owners:
            self._pending_dup_owners.setdefault(key, {}).update(all_owners)
        if all_retake:
            retake_bucket = self._pending_dup_retake.setdefault(key, {})
            for other_key, ids in all_retake.items():
                existing_ids = retake_bucket.setdefault(other_key, [])
                existing_set = set(existing_ids)
                for eid in ids:
                    if eid not in existing_set:
                        existing_set.add(eid)
                        existing_ids.append(eid)

    def _flush_pending(self, queue) -> None:
        if not self._pending_payloads and not self._pending_queue_rows:
            return
        pending_payloads = self._pending_payloads
        pending_owners = self._pending_dup_owners
        pending_retake = self._pending_dup_retake
        pending_queue_rows = self._pending_queue_rows
        batch_started = self._pending_batch_started
        self._pending_payloads = {}
        self._pending_dup_owners = {}
        self._pending_dup_retake = {}
        self._pending_queue_rows = {}
        self._pending_batch_started = None

        if pending_payloads:
            state_dir = client_state_dir(self.client)
            batches: list[TournamentBatch] = []
            total_matches = 0
            for key in sorted(pending_payloads):
                slug, year = key
                payloads = pending_payloads[key]
                if not payloads:
                    continue
                batch_id_set = {p.schedule.event_id for p in payloads}
                owners = {
                    eid: owner
                    for eid, owner in pending_owners.get(key, {}).items()
                    if eid in batch_id_set
                }
                retake = {
                    other_key: filtered
                    for other_key, ids in pending_retake.get(key, {}).items()
                    if (filtered := [eid for eid in ids if eid in batch_id_set])
                }
                for (other_slug, other_year), ids in sorted(retake.items()):
                    mark_duplicates(
                        self.trino,
                        f"{slug}:{year}",
                        other_slug,
                        other_year,
                        ids,
                        state_dir=state_dir,
                    )
                prepared = [
                    replace(payload, schedule=replace(payload.schedule, duplicate_of=owners[eid]))
                    if (eid := payload.schedule.event_id) in owners
                    else payload
                    for payload in payloads
                ]
                batches.append(TournamentBatch(slug, year, prepared))
                total_matches += len(prepared)

            if batches:
                self.client.flush()
                for worker in self._workers:
                    worker.flush()
                write_started = time.monotonic()
                step = self.client.gate.snapshot()["step"] if hasattr(self.client, "gate") else 0
                succeeded = False
                try:
                    write_ready_batches(
                        batches,
                        trino=self.trino,
                        state_dir=state_dir,
                        child_trino_factory=self.child_trino_factory,
                        replace_frame=self.replace_frame,
                    )
                    succeeded = True
                finally:
                    if self._pace_store is not None:
                        self._pace_store.record(
                            "write",
                            self.now_fn().timestamp(),
                            run_id=self.run_id,
                            slug=batches[0].competition_slug,
                            year=batches[0].season_year,
                            step=step,
                            matches=total_matches,
                            write_seconds=time.monotonic() - write_started,
                            batch_seconds=time.monotonic() - (batch_started or write_started),
                            success=succeeded,
                            isolated=False,
                        )
                if _pending_journal_count(self) >= _MID_RUN_JOURNAL_THRESHOLD:
                    self.flush_journal()
                self.matches += total_matches
                self.batches += 1

        if pending_queue_rows:
            self._save(queue, list(pending_queue_rows.values()))

    # -------------------------------------------------------------- steps

    def _slugs(self) -> list[str]:
        if self.scope:
            return sorted({slug for slug, _ in self.scope})
        return sorted(self.denominator.targets())

    def _in_scope(self, slug: str, year: int) -> bool:
        if self.scope:
            return (slug, year) in self.scope
        return self.denominator.is_target(slug)

    def _inventory(self, queue) -> None:
        """List the seasons of every scope slug the queue does not cover yet.

        A non-empty ``allow`` needs its (slug, year) pairs in the queue; an
        empty one needs an ``ALL_SEASONS`` inventory row per target slug, so
        widening the scope file lists what is new and nothing twice.
        """

        queued = {key[:2] for key in queue}
        for slug in self._slugs():
            if self.scope:
                wanted = {year for other, year in self.scope if other == slug}
                key = (slug, INVENTORY, SEASON)
                if all((slug, year) in queued for year in wanted):
                    continue
            else:
                key = (slug, INVENTORY, ALL_SEASONS)
                if key in queue and queue[key].state == DONE:
                    continue
            row = queue.get(key)
            if key in self._touched or (
                row is not None and row.state == RED and row.attempts >= MAX_ATTEMPTS
            ):
                continue
            self._touched.add(key)
            self._before_batch()
            attempts = (row.attempts if row is not None else 0) + 1
            registry = self.denominator.row(slug)
            base = row or QueueRow(*key, PENDING)
            if registry is None or not registry.in_target or registry.espn_id is None:
                raise ValueError(f"history scope names {slug}, not an ESPN target")
            current = registry.current_season_year
            try:
                if current is None:
                    raise EspnParseError(f"{slug} has no current season in the registry")
                refs = collect_refs(
                    lambda page: _fetch(
                        self.client,
                        urls.league_seasons(slug, page, limit=LIST_LIMIT),
                        force_refresh=True,
                    ).body,
                    f"{slug} seasons",
                )
            except _STATUS_ERRORS as exc:
                if isinstance(exc, AllOriginsBlocked):
                    raise
                error = f"{type(exc).__name__}: {exc}"
                logger.warning("ESPN history inventory of %s: %s", slug, error)
                self._save(queue, [self._row(base, state=RED, attempts=attempts, last_error=error)])
                continue
            listed = set()
            for ref in refs:
                match = _SEASON_REF_RE.search(ref)
                if match is None:
                    raise EspnParseError(f"{slug} seasons: not a season $ref {ref!r}")
                listed.add(int(match.group(1)))
            rows = []
            if self.scope:
                years = []
                for year in sorted(wanted, reverse=True):
                    if year not in listed or year > current:
                        continue
                    if year == current:
                        # An explicitly allowed current/latest season joins the
                        # history queue only when its core season is already
                        # closed by the same rule every season gets (#2190:
                        # Euro 2024 is still ESPN's latest, but its core season
                        # ended 2024-07-30).  An active current season is never
                        # collected by the history lane.
                        try:
                            closed = self._season(slug, year).closed
                        except (AllOriginsBlocked, _Stop):
                            raise
                        except _STATUS_ERRORS:
                            # No readable core season, no proof it is closed:
                            # the allowed pair stays red.  Programming errors
                            # propagate: a red row must never hide a bug.
                            closed = False
                        if not closed:
                            continue
                    years.append(year)
                years = tuple(years)
                # An allowed season core does not list (or a current one still
                # open) is a red season row: visible, never tried again.
                rows += [
                    self._row(
                        QueueRow(slug, year, SEASON, RED),
                        attempts=MAX_ATTEMPTS,
                        last_error=f"core lists no past season {year} (current {current})",
                    )
                    for year in sorted(wanted - set(years))
                    if (slug, year) not in queued
                ]
            else:
                years = history_years(listed, current)
            rows.append(self._row(base, state=DONE, matches=len(years), attempts=attempts,
                                  last_error=None))
            rows += [
                self._row(QueueRow(slug, year, SEASON, PENDING))
                for year in years
                if (slug, year) not in queued
            ]
            self._save(queue, rows)
            queued.update(row.key[:2] for row in rows)

    def _order(self, row: QueueRow) -> tuple:
        priority = self.denominator.queue_priority(row.slug)
        return (
            priority if priority else 99,
            _is_qual(row.slug),
            -row.season_year,
            row.slug,
            row.season_type,
        )

    def _next(self, queue) -> QueueRow | None:
        work = [
            row
            for row in queue.values()
            if row.season_year != INVENTORY
            and row.key not in self._touched
            and self._in_scope(row.slug, row.season_year)
            and (
                row.state in (PENDING, LISTED)
                or (row.state == RED and row.attempts < MAX_ATTEMPTS)
            )
        ]
        return min(work, key=self._order) if work else None

    def _expand(self, row: QueueRow, queue) -> None:
        self._before_batch()
        try:
            season = self._season(row.slug, row.season_year)
        except _STATUS_ERRORS as exc:
            if isinstance(exc, AllOriginsBlocked):
                raise
            self._save(
                queue,
                [self._row(row, state=RED, attempts=row.attempts + 1,
                           last_error=f"season: {type(exc).__name__}: {exc}")],
            )
            return
        if not season.types:
            self._save(queue, [self._row(row, state=EMPTY, attempts=row.attempts + 1)])
            return
        self._save(
            queue,
            [
                self._row(QueueRow(row.slug, row.season_year, item.id, PENDING))
                for item in season.types
            ],
            drop=[row.key],
        )

    def _run_type(self, row: QueueRow, queue) -> None:
        slug, year = row.slug, row.season_year
        attempts = row.attempts + 1

        def red(error: str) -> None:
            self._save(queue, [self._row(row, state=RED, attempts=attempts, last_error=error)])

        self._between()
        cached = self._try_cached_season_and_ids(slug, year, row.season_type)
        if cached is not None:
            season, listed = cached
        else:
            self._before_batch()
            try:
                season = self._season(slug, year)
                listed = self._type_ids(slug, year, row.season_type, season.closed)
            except _STATUS_ERRORS as exc:
                if isinstance(exc, AllOriginsBlocked):
                    raise
                red(f"list: {type(exc).__name__}: {exc}")
                return
        seen = self._seen.setdefault((slug, year), set())
        ids = [event_id for event_id in listed if event_id not in seen]
        seen.update(ids)
        if not ids:
            self._before_batch()
            self._save(queue, [self._row(row, state=EMPTY, matches=0, done=0,
                                         failed=0, attempts=attempts, last_error=None)])
            return
        registry = self.denominator.row(slug)
        competition, edition = build_competition(
            registry,
            EditionState(
                slug,
                year,
                season.core.display_name,
                season.core.start,
                season.core.end,
                types=season.types,
            ),
        )
        debt, stored, dup_owners, dup_retake = _load_type_match_state(
            self.trino, self.live_targets, self.now_fn(), slug, year, ids
        )
        if debt:
            raise _Stop(LIVE_DEBT, f"{debt} live match(es) 14-72 h after kickoff unpublished")
        self._last_debt_check = self.now_fn()
        todo = [event_id for event_id in ids if not _collected(stored.get(event_id))]
        done = len(ids) - len(todo)
        failed = 0
        first_error: str | None = None

        def progress(**changes) -> QueueRow:
            return self._row(
                row, matches=len(ids), done=done, failed=failed, last_error=first_error, **changes
            )

        if (
            not (self._use_write_buffer and len(todo) <= BATCH_MATCHES)
            and (
                row.state != LISTED
                or row.matches != len(ids)
                or row.done != done
                or row.failed != failed
                or row.last_error != first_error
            )
        ):
            self._save(queue, [progress(state=LISTED)])
        type_dup_info = (dup_owners, dup_retake)
        for start in range(0, len(todo), BATCH_MATCHES):
            if start:
                self._before_batch(force_debt=True)
            payloads: list[MatchPayload] = []
            interrupted: BaseException | None = None
            self._batch_started = time.monotonic()
            if self._use_write_buffer and self._pending_batch_started is None:
                self._pending_batch_started = self._batch_started
            self._cancel.clear()
            fetched = bounded_fetch(
                todo[start : start + BATCH_MATCHES],
                lambda client, event_id: self._payload(event_id, competition, edition,
                                                       season.closed, client),
                limit=self._worker_limit, check=self._worker_check,
                client_factory=self._new_worker,
            )
            try:
                for event_id, payload, error in fetched:
                    if error is not None:
                        if isinstance(error, (_Stop, LaneClosed, AllOriginsBlocked)):
                            interrupted = interrupted or error
                            self._cancel.set()
                        elif isinstance(error, _STATUS_ERRORS):
                            failed += 1
                            self.failed += 1
                            first_error = first_error or f"{event_id}: {type(error).__name__}: {error}"
                        else:
                            interrupted = interrupted or error
                            self._cancel.set()
                        continue
                    known = stored.get(event_id)
                    payloads.append(known.carried(payload) if known is not None else payload)
                    if not payload.schedule.terminal:
                        failed += 1
                        self.failed += 1
                        first_error = first_error or (
                            f"{event_id}: status {payload.schedule.status} is not terminal"
                        )
            except BaseException as exc:
                interrupted = interrupted or exc
            finally:
                fetched.close()
            if self._use_write_buffer:
                if payloads:
                    self._buffer_payloads(slug, year, payloads, type_dup_info)
                    done += sum(payload.schedule.terminal for payload in payloads)
                if interrupted is not None:
                    self._pending_queue_rows[row.key] = progress(state=LISTED)
                    self._flush_pending(queue)
                    raise interrupted
                if start + BATCH_MATCHES < len(todo):
                    self._pending_queue_rows[row.key] = progress(state=LISTED)
                    self._flush_pending(queue)
            else:
                if payloads:
                    self._write(slug, year, payloads, dup_info=type_dup_info)
                    done += sum(payload.schedule.terminal for payload in payloads)
                if interrupted is not None:
                    self._save(queue, [progress(state=LISTED)])
                    raise interrupted
                if start + BATCH_MATCHES < len(todo):
                    self._save(queue, [progress(state=LISTED)])
        final_row = progress(state=DONE if failed == 0 else RED, attempts=attempts)
        if self._use_write_buffer:
            self._pending_queue_rows[row.key] = final_row
            if (
                self._buffer_size() >= BATCH_MATCHES
                or len(self._pending_payloads) >= MAX_BUFFERED_EDITIONS
                or len(self._pending_queue_rows) >= MAX_BUFFERED_EDITIONS
            ):
                self._flush_pending(queue)
        else:
            self._save(queue, [final_row])

    def run(self) -> HistoryRun:
        reason, detail = IDLE, None
        queue: dict[tuple[str, int, int], QueueRow] | None = None
        try:
            self._between()
            queue = load_queue(self.conn)
            self._inventory(queue)
            while (row := self._next(queue)) is not None:
                self._touched.add(row.key)
                if row.season_type == SEASON:
                    self._expand(row, queue)
                else:
                    self._run_type(row, queue)
            if self._use_write_buffer and queue is not None:
                self._flush_pending(queue)
        except _Stop as stop:
            if self._use_write_buffer and queue is not None:
                try:
                    self._flush_pending(queue)
                except BaseException as flush_exc:
                    reason, detail = ERROR, f"{type(flush_exc).__name__}: {flush_exc}"
                    raise
            reason, detail = stop.reason, stop.detail
        except (LaneClosed, AllOriginsBlocked) as exc:
            if self._use_write_buffer and queue is not None:
                try:
                    self._flush_pending(queue)
                except BaseException as flush_exc:
                    reason, detail = ERROR, f"{type(flush_exc).__name__}: {flush_exc}"
                    raise
            reason, detail = LANE_CLOSED, f"{type(exc).__name__}: {exc}"
        except BaseException as exc:
            reason, detail = ERROR, f"{type(exc).__name__}: {exc}"
            raise
        finally:
            try:
                self._finish(reason, detail)
            finally:
                active_exc = sys.exc_info()[0] is not None
                first_close_exc: Exception | None = None
                for worker in self._workers:
                    try:
                        worker.close()
                    except Exception as close_exc:
                        logger.warning("ESPN history worker close failed: %s", close_exc, exc_info=True)
                        if first_close_exc is None:
                            first_close_exc = close_exc
                    finally:
                        if hasattr(worker, "session"):
                            try:
                                worker.session.close()
                            except Exception as sess_exc:
                                logger.debug("ESPN history worker session close failed: %s", sess_exc, exc_info=True)
                                if first_close_exc is None:
                                    first_close_exc = sess_exc
                if first_close_exc is not None and not active_exc:
                    raise first_close_exc
        logger.info(
            "ESPN history run %s: %s, %d match(es) in %d batch(es), %d failed%s",
            self.run_id, reason, self.matches, self.batches, self.failed,
            f" ({detail})" if detail else "",
        )
        return HistoryRun(reason, self.matches, self.failed, self.batches, detail)

    def _finish(self, reason: str, detail: str | None) -> None:
        try:
            self.client.flush()
            self.flush_journal()
            append_run_row(
                self.conn,
                QueueRow(
                    RUN_ROW, INVENTORY, SEASON, reason,
                    matches=self.matches, done=self.batches, failed=self.failed,
                    last_error=detail, updated_at=self.now_fn(), run_id=self.run_id,
                ),
            )
        except Exception:
            if reason != ERROR:
                raise
            logger.exception("ESPN history run row of %s not written", self.run_id)


def run_history(
    *,
    client,
    trino,
    conn,
    denominator: Denominator,
    scope: Sequence[tuple[str, int]],
    run_id: str,
    deadline: datetime,
    stop_file: Path | None = None,
    task_id: str = "run_history",
    now_fn: Callable[[], datetime] = _utcnow,
    worker_client_factory=None,
    child_trino_factory=None,
    replace_frame=None,
) -> HistoryRun:
    """One run of the history lane until the queue, the budget or the gate ends it.

    ``client`` is an ``EspnHttpClient`` on ``TransportGate(lane="history")``,
    ``trino`` an ``EspnTrinoTableManager`` and ``conn`` its connection (queue,
    request journal).  ``LaneClosed``, the live debt, the stop file and the
    budget end the run cleanly; any other error is raised after the run row.
    """

    if deadline.tzinfo is None:
        raise ValueError("deadline must be timezone-aware")
    return _Runner(
        client=client,
        trino=trino,
        conn=conn,
        denominator=denominator,
        scope=scope,
        run_id=run_id,
        task_id=task_id,
        deadline=deadline,
        stop_file=stop_file,
        now_fn=now_fn,
        worker_client_factory=worker_client_factory,
        child_trino_factory=child_trino_factory,
        replace_frame=replace_frame,
    ).run()


__all__ = [
    "BATCH_MATCHES",
    "CLOSED_AFTER",
    "HISTORY_YEARS",
    "HistoryRun",
    "MAX_ATTEMPTS",
    "QUEUE_COLUMNS",
    "QUEUE_TABLE",
    "QueueRow",
    "append_run_row",
    "default_stop_file",
    "duplicate_owners",
    "mark_duplicates",
    "ensure_queue_table",
    "history_stopped",
    "history_years",
    "live_debt",
    "load_queue",
    "load_scope",
    "run_history",
    "save_rows",
]
