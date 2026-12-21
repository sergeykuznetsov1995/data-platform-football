"""Scope loading, queue persistence, and Bronze state queries for ESPN history."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
import json
import os
from pathlib import Path
from typing import Any, Iterable, Sequence

from scrapers.base.pyiceberg_writer import WriteSpec

from .bronze_schema import BRONZE_DATABASE, MATCH_TABLE
from .history_report import render_live_debt_sql, render_live_debt_where
from .journal import (
    JOURNAL_SCHEMA,
    OPS_DATABASE,
    _execute,
    _literal,
    ops_table_exists,
    sql_columns_to_arrow_schema,
)
from .trino_manager import ensure_pyiceberg_table, extract_pyiceberg_writer, scan_pyiceberg_rows
from .wave_bronze import _MATCH_COLUMNS, BronzeMatch, is_live_debt_match_row, live_debt_bounds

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
DEFAULT_SCOPE_PATH = (
    Path(__file__).resolve().parents[2] / "configs" / "espn" / "history_scope.json"
)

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



class _Stop(Exception):
    def __init__(self, reason: str, detail: str | None = None) -> None:
        super().__init__(detail or reason)
        self.reason = reason
        self.detail = detail
