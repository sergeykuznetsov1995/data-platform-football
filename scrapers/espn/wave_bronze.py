"""Registry contexts and Bronze state readers for ESPN waves."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta, timezone
import json
import logging
from typing import Any, Iterable, Mapping

from . import editions_store
from .bronze_rows import PENDING, RawRef
from .bronze_schema import BRONZE_DATABASE, MATCH_TABLE
from .criterion import targets_literal
from .denominator import DenominatorRow
from .editions import EditionState
from .history_report import DEBT_FROM, DEBT_TO, render_live_debt_rows_sql
from .models import (
    AgeClass,
    CapabilityState,
    Competition,
    Edition,
    EntityCapabilities,
    Gender,
)
from .parser_contracts import ScheduleParseState, ScheduleRow
from .schedule_parser import STALE_OPEN_STATUSES, STATUS_MAP
from .trino_manager import extract_pyiceberg_writer, scan_pyiceberg_rows

logger = logging.getLogger(__name__)

STALE_AFTER = timedelta(days=3)
_MATCH = f"iceberg.{BRONZE_DATABASE}.{MATCH_TABLE}"
_UNKNOWN = EntityCapabilities(
    CapabilityState.UNKNOWN, CapabilityState.UNKNOWN, CapabilityState.UNKNOWN
)

# --------------------------------------------------------------- registry


def build_competition(
    row: DenominatorRow, edition_state: EditionState
) -> tuple[Competition, Edition]:
    """Registry row + one edition of the cache -> parser context."""

    edition = Edition(
        edition_state.year,
        edition_state.display_name,
        edition_state.start,
        edition_state.end,
        True,
        _UNKNOWN,
        edition_state.types,
    )
    competition = Competition(
        row.espn_id,
        row.slug,
        row.name,
        Gender.MALE,
        AgeClass.SENIOR,
        row.live,
        (edition,),
    )
    return competition, edition


def target_competitions(
    rows: Iterable[DenominatorRow], snapshot: editions_store.EditionsSnapshot
) -> dict[int, Competition]:
    """``espn_id -> Competition`` with every open edition, for the day parser."""

    targets: dict[int, Competition] = {}
    for row in rows:
        editions = tuple(
            build_competition(row, state)[1] for state in snapshot.open_of(row.slug)
        )
        if not editions:
            logger.warning("ESPN %s has no open edition, left out of the wave", row.slug)
            continue
        targets[row.espn_id] = Competition(
            row.espn_id, row.slug, row.name, Gender.MALE, AgeClass.SENIOR, row.live, editions
        )
    return targets


def live_rows(denominator) -> list[DenominatorRow]:
    rows = []
    for slug in sorted(denominator.live_targets()):
        row = denominator.row(slug)
        if row.espn_id is None:
            logger.warning("ESPN live target %s has no espn_id, left out", slug)
            continue
        rows.append(row)
    return rows


# ------------------------------------------------------------------ bronze

_MATCH_COLUMNS = (
    "competition_slug",
    "season_year",
    "event_id",
    "kickoff",
    "kickoff_confirmed",
    "status",
    "status_map_version",
    "terminal",
    "played_final",
    "terminal_nonplayed",
    "home_team_id",
    "home_team",
    "away_team_id",
    "away_team",
    "home_score",
    "away_score",
    "venue_id",
    "venue",
    "attendance",
    "duplicate_of",
    "parse_state",
    "parser_version",
    "disposition",
    "lineup_state",
    "raw_uri",
    "raw_sha256",
    "_source_fetched_at",
    "first_published_at",
    "status_checked_at",
    "home_shootout",
    "away_shootout",
    "rechecked_at",
)


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def _naive(value: datetime) -> datetime:
    return value.astimezone(timezone.utc).replace(tzinfo=None)


@dataclass(frozen=True, slots=True)
class BronzeMatch:
    """The fields of one ``espn_match`` row a wave compares and rebuilds."""

    competition_slug: str
    season_year: int
    event_id: int
    kickoff: datetime
    kickoff_confirmed: bool
    status: str
    status_map_version: str
    terminal: bool
    played_final: bool
    terminal_nonplayed: bool
    home_team_id: int
    home_team: str
    away_team_id: int
    away_team: str
    home_score: int | None
    away_score: int | None
    venue_id: int | None
    venue: str | None
    attendance: int | None
    duplicate_of: str | None
    parse_state: str
    parser_version: str
    disposition: str | None
    lineup_state: str
    raw_uri: str
    raw_sha256: str
    source_fetched_at: datetime
    first_published_at: datetime | None = None
    status_checked_at: datetime | None = None
    home_shootout: int | None = None
    away_shootout: int | None = None
    rechecked_at: datetime | None = None

    @classmethod
    def from_row(cls, row: Sequence[Any]) -> "BronzeMatch":
        values = dict(zip(_MATCH_COLUMNS, row))
        values["source_fetched_at"] = values.pop("_source_fetched_at")
        values["kickoff"] = _aware(values["kickoff"])
        if values["status_checked_at"] is not None:
            values["status_checked_at"] = _aware(values["status_checked_at"])
        values["season_year"] = int(values["season_year"])
        values["event_id"] = int(values["event_id"])
        return cls(**values)

    @property
    def summary_captured(self) -> bool:
        return self.lineup_state != PENDING

    def raw_ref(self) -> RawRef:
        return RawRef(self.raw_uri, self.raw_sha256, self.source_fetched_at)

    def carried(self, payload: MatchPayload) -> MatchPayload:
        """``payload`` with the stored ``first_published_at`` and
        ``rechecked_at`` carried over (a recheck sets its own)."""

        changes: dict[str, Any] = {}
        if self.first_published_at is not None:
            changes["first_published_at"] = self.first_published_at
        if payload.rechecked_at is None and self.rechecked_at is not None:
            changes["rechecked_at"] = self.rechecked_at
        return replace(payload, **changes) if changes else payload

    def schedule_row(
        self,
        competition: Competition,
        edition: Edition,
        *,
        status: str | None = None,
        scores: tuple[int, int] | None = None,
    ) -> ScheduleRow:
        """The schedule row this bronze row was written from (no day lists it).

        ``status`` replaces the stored one (a core status check), ``scores``
        the stored score of a match that became a played final; the match row
        it gives equals the stored row except for those fields.  The stored
        shootout (a day score wins over the Summary one) rides in
        ``extra_json`` in the shape of a day row, so a rewrite keeps it.
        """

        name = status or self.status
        semantics = STATUS_MAP.get(name) if status else None
        played = semantics.played_final if semantics else self.played_final
        if scores is not None:
            home, away = scores
        else:
            home = self.home_score if played else None
            away = self.away_score if played else None
        shootout = {
            side: {"competitor": {"shootoutScore": value}}
            for side, value in (("home", self.home_shootout), ("away", self.away_shootout))
            if played and scores is None and value is not None
        }
        return ScheduleRow(
            scope_id=competition.scope_id(edition),
            competition_id=competition.espn_id,
            competition_slug=self.competition_slug,
            source_season_year=self.season_year,
            event_id=self.event_id,
            kickoff=self.kickoff,
            status=name,
            status_map_version=self.status_map_version,
            terminal=semantics.terminal if semantics else self.terminal,
            played_final=played,
            terminal_nonplayed=(
                semantics.terminal_nonplayed if semantics else self.terminal_nonplayed
            ),
            summary_required=played,
            home_team_id=self.home_team_id,
            home_team=self.home_team,
            away_team_id=self.away_team_id,
            away_team=self.away_team,
            home_score=home,
            away_score=away,
            venue_id=self.venue_id,
            venue=self.venue,
            attendance=str(self.attendance) if self.attendance is not None else None,
            attendance_value=self.attendance,
            league=competition.name,
            season=str(self.season_year),
            game=f"{self.kickoff.date().isoformat()} {self.home_team}-{self.away_team}",
            game_id=self.event_id,
            league_id=self.competition_slug,
            date=self.kickoff,
            match_date=self.kickoff,
            home_goals=str(home) if home is not None else None,
            away_goals=str(away) if away is not None else None,
            parser_version=self.parser_version,
            extra_json=json.dumps({"sides": shootout}, sort_keys=True) if shootout else "{}",
            kickoff_confirmed=self.kickoff_confirmed,
            duplicate_of=self.duplicate_of,
            parse_state=ScheduleParseState(self.parse_state),
        )


def _select(where: str) -> str:
    return f"SELECT {', '.join(_MATCH_COLUMNS)} FROM {_MATCH} WHERE {where}"


def _naive_opt(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def live_debt_bounds(
    live_targets: Iterable[str], now: datetime
) -> tuple[set[str], datetime, datetime]:
    """Validate live targets and timezone-aware ``now``; return ``(targets, since, until)``."""
    targets = tuple(live_targets)
    targets_literal(targets)
    if now.tzinfo is None:
        raise ValueError("time must be timezone-aware")
    target_set = set(targets)
    since_naive = _naive(now - DEBT_FROM)
    until_naive = _naive(now - DEBT_TO)
    return target_set, since_naive, until_naive


def is_live_debt_match_row(
    row: Mapping[str, Any],
    target_set: set[str],
    since_naive: datetime,
    until_naive: datetime,
) -> bool:
    """Exact Python equivalent of ``history_report._LIVE_DEBT_WHERE``."""
    kickoff = _naive_opt(row.get("kickoff"))
    status_checked = _naive_opt(row.get("status_checked_at"))
    return (
        row.get("duplicate_of") is None
        and row.get("competition_slug") in target_set
        and kickoff is not None
        and since_naive < kickoff < until_naive
        and row.get("first_published_at") is None
        and row.get("disposition") != "withdrawn"
        and not (
            (row.get("terminal_nonplayed") is True or row.get("status") == "STATUS_POSTPONED")
            and status_checked is not None
            and status_checked > kickoff
        )
    )


def _match_from_record(record: Mapping[str, Any]) -> BronzeMatch:
    return BronzeMatch.from_row([record[col] for col in _MATCH_COLUMNS])


def bronze_window(trino, start: date, end: date) -> list[BronzeMatch]:
    """Matches with kickoff (UTC) in ``[start, end]`` days."""
    lower = datetime.combine(start, time())
    upper = datetime.combine(end + timedelta(days=1), time())
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

        expr = And(GreaterThanOrEqual("kickoff", lower), LessThan("kickoff", upper))
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=_MATCH_COLUMNS,
            row_filter_expr=expr,
            missing_ok=True,
        )
        return [
            _match_from_record(rec)
            for rec in records
            if (ko := _naive_opt(rec.get("kickoff"))) is not None and lower <= ko < upper
        ]

    rows = trino.execute_query(
        _select("kickoff >= ? AND kickoff < ?"),
        (lower, upper),
    )
    return [BronzeMatch.from_row(row) for row in rows]


def bronze_live_debt(
    trino, live_targets: Iterable[str], now: datetime
) -> list[BronzeMatch]:
    """Matches that currently pause history, including ones outside day lists."""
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
            columns=_MATCH_COLUMNS,
            row_filter_expr=expr,
            missing_ok=True,
        )
        return [
            _match_from_record(rec)
            for rec in records
            if is_live_debt_match_row(rec, target_set, since_naive, until_naive)
        ]

    rows = trino.execute_query(
        render_live_debt_rows_sql(_MATCH_COLUMNS, live_targets, now)
    )
    return [BronzeMatch.from_row(row) for row in rows]


def bronze_unresolved_moved(trino, now: datetime) -> list[BronzeMatch]:
    """Retain unresolved moved matches after their old scoreboard day is gone.

    A confirmed future kickoff waits until due; an unconfirmed date remains
    unresolved. These small core reads do not spend Summary downloads.
    """
    cutoff = _naive(now)
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo, IsNull

        expr = And(
            EqualTo("disposition", "moved"),
            EqualTo("terminal", False),
            IsNull("duplicate_of"),
            IsNull("first_published_at"),
        )
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=_MATCH_COLUMNS,
            row_filter_expr=expr,
            missing_ok=True,
        )
        return [
            _match_from_record(rec)
            for rec in records
            if rec.get("disposition") == "moved"
            and rec.get("terminal") is False
            and rec.get("duplicate_of") is None
            and rec.get("first_published_at") is None
            and (
                ((ko := _naive_opt(rec.get("kickoff"))) is not None and ko <= cutoff)
                or rec.get("kickoff_confirmed") is False
            )
        ]

    rows = trino.execute_query(
        _select("disposition = 'moved' AND NOT terminal AND duplicate_of IS NULL "
                "AND first_published_at IS NULL AND (kickoff <= ? OR NOT kickoff_confirmed)"),
        (cutoff,),
    )
    return [BronzeMatch.from_row(row) for row in rows]


def bronze_stale(trino, now: datetime) -> list[BronzeMatch]:
    """Open POSTPONED/SUSPENDED matches older than ``STALE_AFTER``."""
    cutoff = _naive(now - STALE_AFTER)
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo, In, LessThan

        expr = And(
            In("status", sorted(STALE_OPEN_STATUSES)),
            EqualTo("terminal", False),
            LessThan("kickoff", cutoff),
        )
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=_MATCH_COLUMNS,
            row_filter_expr=expr,
            missing_ok=True,
        )
        return [
            _match_from_record(rec)
            for rec in records
            if rec.get("status") in STALE_OPEN_STATUSES
            and rec.get("terminal") is False
            and (ko := _naive_opt(rec.get("kickoff"))) is not None
            and ko < cutoff
        ]

    statuses = ", ".join(f"'{name}'" for name in sorted(STALE_OPEN_STATUSES))
    rows = trino.execute_query(
        _select(f"status IN ({statuses}) AND NOT terminal AND kickoff < ?"),
        (cutoff,),
    )
    return [BronzeMatch.from_row(row) for row in rows]


def bronze_matches(
    trino, slug: str, season_year: int, event_ids: Iterable[int]
) -> dict[int, BronzeMatch]:
    ids = sorted({int(event_id) for event_id in event_ids})
    if not ids:
        return {}
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo, In

        expr = And(
            EqualTo("competition_slug", slug),
            EqualTo("season_year", int(season_year)),
            In("event_id", ids),
        )
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=_MATCH_COLUMNS,
            row_filter_expr=expr,
            missing_ok=True,
        )
        return {
            match.event_id: match
            for match in (_match_from_record(rec) for rec in records)
        }

    rows = trino.execute_query(
        _select(
            "competition_slug = ? AND season_year = ? AND event_id IN ("
            + ", ".join(str(event_id) for event_id in ids)
            + ")"
        ),
        (slug, int(season_year)),
    )
    return {match.event_id: match for match in map(BronzeMatch.from_row, rows)}


def bronze_edition_terminal(trino) -> dict[str, dict[int, bool]]:
    """``slug -> year -> every bronze match terminal`` (closes old editions)."""
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=("competition_slug", "season_year", "terminal"),
            missing_ok=True,
        )
        grouped: dict[tuple[str, int], list[bool]] = {}
        for rec in records:
            slug = rec.get("competition_slug")
            year = rec.get("season_year")
            if slug is None or year is None:
                continue
            vals = grouped.setdefault((str(slug), int(year)), [])
            if rec.get("terminal") is not None:
                vals.append(bool(rec["terminal"]))
        result: dict[str, dict[int, bool]] = {}
        for (slug, year), vals in grouped.items():
            result.setdefault(slug, {})[year] = bool(vals) and all(vals)
        return result

    rows = trino.execute_query(
        f"SELECT competition_slug, season_year, bool_and(terminal) FROM {_MATCH} "
        "GROUP BY competition_slug, season_year"
    )
    result = {}
    for slug, year, terminal in rows:
        result.setdefault(slug, {})[int(year)] = bool(terminal)
    return result
