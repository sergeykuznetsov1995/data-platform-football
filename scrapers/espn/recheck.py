"""Recheck of captured matches and the "not worse" rule (#1506).

ESPN sometimes completes a match later (lineups of lower leagues about a week
after it) and sometimes answers with a cut Summary (players without
statistics, no team statistics).  The contour downloads each Summary once;

* **recheck** — one more download at kickoff + 7…10 days (the 00 wave) of a
  played, captured match that is incomplete: ``valid_empty`` /
  ``lineup_anomaly``, or a part (lineup, team statistics, events) not
  captured while at least ``LEAGUE_SHARE`` of the league's matches of the last
  ``LEAGUE_DAYS`` days have it.  ``rechecked_at`` is set whatever the outcome:
  there is no second recheck.  Complete matches are never rechecked.
* **sample** — ``event_id % SAMPLE_MOD == 0`` (5 %) of the captured matches
  once in the first 00 wave after ``first_published_at`` + 24 h and + 72 h:
  when does ESPN complete a match (journal only, ``rechecked_at`` untouched).
* **not worse** (``compare_parts``) — any repeated Summary (recheck, sample,
  a status change after capture) is compared, parsed, with the stored one:
  a loss of part counts, parse quality or protected match fields keeps the
  stored parse and its exact raw body and journals ``downgrade_rejected``.

Journal ``iceberg.ops.espn_recheck_v1``: one row per attempt with the parts
before and after and the outcome; the morning report counts
``downgrade_rejected`` and the recheck fill rate per league from it, the stall
watch alerts on ``downgrade_rejected``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from typing import Any, Mapping, NamedTuple, Sequence

from scrapers.base.pyiceberg_writer import WriteSpec

from .bronze_schema import BRONZE_DATABASE, LINEUP_STAT_COLUMNS, MATCH_TABLE, TEAM_STAT_COLUMNS
from .journal import (
    JOURNAL_SCHEMA,
    OPS_DATABASE,
    _execute,
    _literal,
    sql_columns_to_arrow_schema,
)
from .parser_contracts import SummaryDisposition, SummaryParseResult
from .trino_manager import (
    ensure_pyiceberg_table,
    extract_pyiceberg_writer,
    scan_pyiceberg_rows,
)

RECHECK_TABLE_NAME = "espn_recheck_v1"
RECHECK_TABLE = f"{JOURNAL_SCHEMA}.{RECHECK_TABLE_NAME}"
RECHECK_COLUMNS = (
    ("checked_at", "timestamp(6)"),
    ("run_id", "varchar"),
    ("slug", "varchar"),
    ("season_year", "integer"),
    ("event_id", "bigint"),
    ("kind", "varchar"),
    ("before_parts", "varchar"),
    ("after_parts", "varchar"),
    ("outcome", "varchar"),
)
RECHECK_ARROW_SCHEMA = sql_columns_to_arrow_schema(RECHECK_COLUMNS)

# Kinds of a repeated Summary.
RECHECK = "recheck"
SAMPLE_24H = "sample_24h"
SAMPLE_72H = "sample_72h"
# A status change of a captured match whose stored Summary body changed.
REFRESH = "refresh"
KINDS = (RECHECK, SAMPLE_24H, SAMPLE_72H, REFRESH)

# Outcomes.
FILLED = "filled"
SAME = "same"
CHANGED = "changed"
DOWNGRADE_REJECTED = "downgrade_rejected"
FAILED = "failed"

PARTS = ("lineup", "player_stats", "team_stats", "events")
_MATCH_FIELDS = (
    "group_name", "season_type_id", "season_type_name", "stage_slug",
    "season_start_date", "season_end_date", "advance_team_id", "officials_json",
)

JournalParts = Mapping[str, int | str | list[str]]


class PartsComparison(NamedTuple):
    before: JournalParts
    after: JournalParts
    outcome: str


RECHECK_MIN_AGE = timedelta(days=7)
RECHECK_MAX_AGE = timedelta(days=10)
LEAGUE_DAYS = 30
LEAGUE_SHARE = 0.5
SAMPLE_MOD = 20
SAMPLE_AGES = {SAMPLE_24H: timedelta(hours=24), SAMPLE_72H: timedelta(hours=72)}
# The sample runs in the 00 wave: one day of first publications per window.
SAMPLE_WINDOW = timedelta(days=1)

_MATCH = f"iceberg.{BRONZE_DATABASE}.{MATCH_TABLE}"
_BATCH_ROWS = 500


# ------------------------------------------------------------------ rule


def summary_parts(summary: SummaryParseResult) -> dict[str, int]:
    """Filled units per part: lineup rows, players with statistics, team
    statistic values, events."""

    return {
        "lineup": len(summary.lineup),
        "player_stats": sum(
            any(getattr(row, name) is not None for name in LINEUP_STAT_COLUMNS)
            for row in summary.lineup
        ),
        "team_stats": sum(
            getattr(row, name) is not None
            for row in summary.matchsheet
            for name in TEAM_STAT_COLUMNS
        ),
        "events": len(summary.events),
    }


def _content(summary: SummaryParseResult) -> tuple:
    return (
        summary.disposition,
        summary.anomalies,
        summary.lineup,
        summary.matchsheet,
        summary.events,
        tuple(getattr(summary, field) for field in _MATCH_FIELDS),
    )


def compare_summaries(old: SummaryParseResult, new: SummaryParseResult) -> PartsComparison:
    """Select a whole Summary, recording only counts, field names and parser labels."""
    before, after = summary_parts(old), summary_parts(new)
    old_detail: dict[str, str | list[str]] = {}
    new_detail: dict[str, str | list[str]] = {}
    falling = [part for part in PARTS if after[part] < before[part]]
    if falling:
        new_detail["falling_parts"] = falling
    lost = [
        field for field in _MATCH_FIELDS
        if getattr(old, field) is not None and getattr(new, field) is None
    ]
    if lost:
        new_detail["lost_fields"] = lost

    became_malformed = (
        new.disposition == SummaryDisposition.SOURCE_MALFORMED
        and old.disposition != SummaryDisposition.SOURCE_MALFORMED
    )
    worse_lineup = new.disposition == SummaryDisposition.LINEUP_ANOMALY and (
        old.disposition == SummaryDisposition.CAPTURED
        or (
            old.disposition == SummaryDisposition.LINEUP_ANOMALY
            and not set(new.anomalies).issubset(old.anomalies)
        )
    )
    if became_malformed or worse_lineup:
        old_detail["disposition"] = old.disposition.value
        new_detail["disposition"] = new.disposition.value
    if worse_lineup:
        old_detail["anomalies"] = sorted(set(old.anomalies))
        new_detail["anomalies"] = sorted(set(new.anomalies))

    if new_detail:
        return PartsComparison(
            {**before, **old_detail}, {**after, **new_detail}, DOWNGRADE_REJECTED
        )
    if any(after[part] > before[part] for part in PARTS):
        return PartsComparison(before, after, FILLED)
    outcome = SAME if _content(old) == _content(new) else CHANGED
    return PartsComparison(before, after, outcome)


def compare_parts(old: SummaryParseResult, new: SummaryParseResult) -> str:
    """Return the recheck outcome, including for offline raw replays."""
    return compare_summaries(old, new).outcome


# ------------------------------------------------------------------ plan


def _ts(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("timestamps must be timezone-aware")
    naive = value.astimezone(timezone.utc).replace(tzinfo=None)
    return f"TIMESTAMP '{naive.isoformat(sep=' ', timespec='microseconds')}'"


def build_candidates_sql(now: datetime) -> str:
    """``competition_slug, season_year, event_id, kind`` due in the 00 wave at ``now``."""

    parts = ("lineup_state", "team_stats_state", "events_state")
    missing = " OR ".join(
        f"({column} <> 'captured' AND {column}_share >= {LEAGUE_SHARE})"
        for column in parts
    )
    shares = ",\n           ".join(
        f"avg(IF(league_match, IF({column} = 'captured', 1.0, 0.0), NULL)) "
        f"OVER league AS {column}_share"
        for column in parts
    )
    samples = ",\n           ".join(
        f"(event_id % {SAMPLE_MOD} = 0 AND first_published_at > {_ts(now - age - SAMPLE_WINDOW)} "
        f"AND first_published_at <= {_ts(now - age)}) AS {kind}"
        for kind, age in SAMPLE_AGES.items()
    )
    kinds = ", ".join(f"('{kind}')" for kind in (RECHECK, *SAMPLE_AGES))
    due_samples = " OR ".join(f"(kind = '{kind}' AND {kind})" for kind in SAMPLE_AGES)
    return f"""WITH matches AS (
    SELECT competition_slug, season_year, event_id, kickoff, disposition, rechecked_at,
           lineup_state, team_stats_state, events_state,
           (lineup_state <> 'pending' AND kickoff >= {_ts(now - timedelta(days=LEAGUE_DAYS))}
            AND kickoff < {_ts(now)}) AS league_match,
           {samples}
    FROM {_MATCH}
    WHERE played_final
), scored AS (
    SELECT matches.*, {shares}
    FROM matches
    WHERE league_match OR {" OR ".join(SAMPLE_AGES)}
    WINDOW league AS (PARTITION BY competition_slug ORDER BY event_id
                      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
)
SELECT competition_slug, season_year, event_id, kind
FROM scored CROSS JOIN (VALUES {kinds}) AS kinds(kind)
WHERE (kind = '{RECHECK}' AND league_match AND competition_slug IS NOT NULL AND rechecked_at IS NULL
       AND kickoff >= {_ts(now - RECHECK_MAX_AGE)} AND kickoff <= {_ts(now - RECHECK_MIN_AGE)}
       AND (disposition IN ('valid_empty', 'lineup_anomaly') OR {missing}))
   OR {due_samples}"""


_RECHECK_SCAN_COLUMNS = (
    "competition_slug",
    "season_year",
    "event_id",
    "kickoff",
    "disposition",
    "rechecked_at",
    "lineup_state",
    "team_stats_state",
    "events_state",
    "first_published_at",
)


def _naive_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def evaluate_recheck_candidates(
    match_rows: Sequence[Mapping[str, Any]], now: datetime
) -> list[tuple[Any, int, int, str]]:
    """Pure Python equivalent of ``build_candidates_sql`` with SQL 3-valued NULL parity."""
    if now.tzinfo is None:
        raise ValueError("timestamps must be timezone-aware")
    now_naive = now.astimezone(timezone.utc).replace(tzinfo=None)
    league_min_kickoff = now_naive - timedelta(days=LEAGUE_DAYS)
    recheck_min_kickoff = now_naive - RECHECK_MAX_AGE
    recheck_max_kickoff = now_naive - RECHECK_MIN_AGE
    sample_windows = {
        kind: (now_naive - age - SAMPLE_WINDOW, now_naive - age)
        for kind, age in SAMPLE_AGES.items()
    }
    parts = ("lineup_state", "team_stats_state", "events_state")

    scored: list[tuple[Mapping[str, Any], datetime | None, bool, dict[str, bool]]] = []
    league_by_slug: dict[Any, list[Mapping[str, Any]]] = {}

    for row in match_rows:
        if row.get("played_final") is not True:
            continue
        kickoff = _naive_utc(row.get("kickoff"))
        first_pub = _naive_utc(row.get("first_published_at"))
        lineup_state = row.get("lineup_state")
        event_id = row.get("event_id")
        league_match = (
            lineup_state is not None
            and lineup_state != "pending"
            and kickoff is not None
            and league_min_kickoff <= kickoff < now_naive
        )
        due_samples = {
            kind: (
                event_id is not None
                and int(event_id) % SAMPLE_MOD == 0
                and first_pub is not None
                and lo < first_pub <= hi
            )
            for kind, (lo, hi) in sample_windows.items()
        }
        if not league_match and not any(due_samples.values()):
            continue
        scored.append((row, kickoff, league_match, due_samples))
        if league_match:
            league_by_slug.setdefault(row.get("competition_slug"), []).append(row)

    shares: dict[Any, dict[str, float]] = {}
    for slug, group in league_by_slug.items():
        count = len(group)
        shares[slug] = {
            col: sum(1.0 if item.get(col) == "captured" else 0.0 for item in group) / count
            for col in parts
        }

    candidates: list[tuple[Any, int, int, str]] = []
    for row, kickoff, league_match, due_samples in scored:
        slug = row.get("competition_slug")
        year = row.get("season_year")
        event_id = row.get("event_id")
        if (
            league_match
            and slug is not None
            and row.get("rechecked_at") is None
            and kickoff is not None
            and recheck_min_kickoff <= kickoff <= recheck_max_kickoff
        ):
            slug_shares = shares.get(slug, {})
            missing = any(
                row.get(col) is not None
                and row.get(col) != "captured"
                and slug_shares.get(col, 0.0) >= LEAGUE_SHARE
                for col in parts
            )
            if row.get("disposition") in ("valid_empty", "lineup_anomaly") or missing:
                candidates.append((slug, int(year), int(event_id), RECHECK))
        for kind in SAMPLE_AGES:
            if due_samples[kind]:
                candidates.append((slug, int(year), int(event_id), kind))
    return candidates


def select_candidates(rows: Sequence[Sequence[Any]]) -> dict[int, tuple[str, int, str]]:
    """``event_id -> (slug, season_year, kind)``; a recheck wins over a sample."""

    order = {kind: index for index, kind in enumerate(KINDS)}
    chosen: dict[int, tuple[str, int, str]] = {}
    for slug, year, event_id, kind in rows:
        event_id = int(event_id)
        current = chosen.get(event_id)
        if current is None or order[kind] < order[current[2]]:
            chosen[event_id] = (str(slug), int(year), str(kind))
    return chosen


def plan_recheck(trino, now: datetime) -> dict[int, tuple[str, int, str]]:
    """Rechecks and samples due in the 00 wave at ``now``."""
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import EqualTo

        if now.tzinfo is None:
            raise ValueError("timestamps must be timezone-aware")
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=("played_final", *_RECHECK_SCAN_COLUMNS),
            row_filter_expr=EqualTo("played_final", True),
            missing_ok=True,
        )
        return select_candidates(evaluate_recheck_candidates(records, now))

    return select_candidates(trino.execute_query(build_candidates_sql(now)))


# --------------------------------------------------------------- journal


def journalled(
    trino, slug: str, season_year: int, rechecks: Mapping[int, str]
) -> dict[int, str]:
    """``event_id -> outcome`` of the ``rechecks`` (``event_id -> kind``) the
    journal already has with that kind: each is downloaded at most once.  A
    ``failed`` outcome is kept only when no other row of the pair exists."""

    if not rechecks:
        return {}
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo, In

        ids = sorted({int(event_id) for event_id in rechecks})
        expr = And(
            EqualTo("slug", slug),
            EqualTo("season_year", int(season_year)),
            In("event_id", ids),
        )
        records = scan_pyiceberg_rows(
            pywriter,
            OPS_DATABASE,
            RECHECK_TABLE_NAME,
            columns=("event_id", "kind", "outcome"),
            row_filter_expr=expr,
            missing_ok=True,
        )
        rows = [(r["event_id"], r["kind"], r["outcome"]) for r in records]
    else:
        ids_sql = ", ".join(str(int(event_id)) for event_id in sorted(rechecks))
        rows = trino.execute_query(
            f"SELECT DISTINCT event_id, kind, outcome FROM {RECHECK_TABLE} "
            f"WHERE slug = ? AND season_year = ? AND event_id IN ({ids_sql})",
            (slug, int(season_year)),
        )
    done: dict[int, str] = {}
    for event_id, kind, outcome in rows:
        event_id = int(event_id)
        if rechecks.get(event_id) == kind and done.get(event_id) in (None, FAILED):
            done[event_id] = str(outcome)
    return done


def ensure_recheck_table(conn) -> None:
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        ensure_pyiceberg_table(
            pywriter,
            OPS_DATABASE,
            RECHECK_TABLE_NAME,
            RECHECK_ARROW_SCHEMA,
        )
        return
    _execute(conn, f"CREATE SCHEMA IF NOT EXISTS {JOURNAL_SCHEMA}")
    columns = ", ".join(f"{name} {sql_type}" for name, sql_type in RECHECK_COLUMNS)
    _execute(conn, f"CREATE TABLE IF NOT EXISTS {RECHECK_TABLE} ({columns})")


def recheck_row(
    *,
    checked_at: datetime,
    run_id: str,
    slug: str,
    season_year: int,
    event_id: int,
    kind: str,
    before: JournalParts | None,
    after: JournalParts | None,
    outcome: str,
) -> dict[str, Any]:
    if kind not in KINDS:
        raise ValueError(f"unknown recheck kind {kind!r}")
    return {
        "checked_at": checked_at,
        "run_id": run_id,
        "slug": slug,
        "season_year": season_year,
        "event_id": event_id,
        "kind": kind,
        "before_parts": json.dumps(dict(before), sort_keys=True) if before is not None else None,
        "after_parts": json.dumps(dict(after), sort_keys=True) if after is not None else None,
        "outcome": outcome,
    }


def flush_rechecks(conn, rows: Sequence[Mapping[str, Any]]) -> int:
    if not rows:
        return 0
    pywriter = extract_pyiceberg_writer(conn)
    if pywriter is not None:
        from pyiceberg.exceptions import NoSuchTableError

        spec = WriteSpec(
            database=OPS_DATABASE,
            table=RECHECK_TABLE_NAME,
            mode="append",
            natural_key=(),
            scope_filter={},
            source="espn",
        )
        try:
            pywriter.commit_batch(rows, spec)
        except NoSuchTableError:
            ensure_recheck_table(pywriter)
            pywriter.commit_batch(rows, spec)
        return len(rows)

    names = ", ".join(name for name, _ in RECHECK_COLUMNS)
    for start in range(0, len(rows), _BATCH_ROWS):
        values = ", ".join(
            "("
            + ", ".join(_literal(row.get(name), sql_type) for name, sql_type in RECHECK_COLUMNS)
            + ")"
            for row in rows[start : start + _BATCH_ROWS]
        )
        _execute(conn, f"INSERT INTO {RECHECK_TABLE} ({names}) VALUES {values}")
    return len(rows)


__all__ = [
    "CHANGED",
    "DOWNGRADE_REJECTED",
    "FAILED",
    "FILLED",
    "KINDS",
    "PARTS",
    "RECHECK",
    "RECHECK_ARROW_SCHEMA",
    "RECHECK_COLUMNS",
    "RECHECK_TABLE",
    "RECHECK_TABLE_NAME",
    "REFRESH",
    "SAME",
    "SAMPLE_24H",
    "SAMPLE_72H",
    "build_candidates_sql",
    "compare_parts",
    "compare_summaries",
    "ensure_recheck_table",
    "evaluate_recheck_candidates",
    "flush_rechecks",
    "journalled",
    "plan_recheck",
    "recheck_row",
    "select_candidates",
    "summary_parts",
]
