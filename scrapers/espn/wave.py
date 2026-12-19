"""Current-data waves of the ESPN contour: plan, per-tournament run, summary (#1504).

A wave (``dag_espn_current``, 00/06/12/18 UTC) reads the day statuses of
yesterday and today (UTC) from ``all/scoreboard`` (a day with exactly 1000
events is topped up league by league), compares them with bronze and plans
only the tournament-seasons with something new: a final without a captured
Summary, a changed status/score/kickoff, or a known match that left its day.
Each tournament prepares its new finals independently (cache-first Summary,
one download per match). The current DAG publishes ready editions together.
Each tournament retains its own outcome and first error.

A match that left its day is checked through fixed core status and event
metadata endpoints: status 404 -> ``withdrawn``; a known status and validated
event identity/date -> ``moved`` with the current kickoff. Unpublished moved
matches remain eligible outside the scoreboard window; a confirmed future
kickoff waits until due. Metadata failures preserve the row and fail its
tournament. The wave warns above ``ESPN_WITHDRAWN_ALERT`` withdrawals.

Every match in the live-debt window remains eligible too, even after its ESPN
day leaves the two-day scoreboard window. This makes the current lane repair a
late final or retry an unpublished final before history is allowed to resume.

Freshness meter (#1505): every match row carries ``status_checked_at`` (when
its status was read) and ``first_published_at`` (carried from the stored row,
never moved by a republication).  A match that is not a played final and
whose stored status predates kickoff + 2 h is written once more with a day
status read after that moment.  The 00 wave also reads the core event list
of every live tournament for the last three ESPN days: an event core lists
that neither bronze nor the fetched days have is taken from its league day
(``topup_days`` of its tournament) and planned like any other match.

A manual run with a window (``since``/``until``, #1508) plans those days
instead of yesterday and today and compares the core list over them: the
catch-up of a tail, without rechecks and stale checks.

Recheck and "not worse" (#1506, ``recheck.py``): a captured match is written
again only when its status, kickoff, score or shootout changes (a new parser
replays the stored body, 0 bytes).  The 00 wave adds the rechecks (kickoff +
7…10 days, incomplete matches only) and the 5 % sample (+24 h / +72 h); any
repeated Summary is compared, parsed, with the stored one and a poorer answer
never replaces a richer one (``downgrade_rejected`` in the recheck journal).

Pure functions: the client (``EspnHttpClient``), Trino (``TrinoTableManager``)
and the journal connection come in as parameters, the DAG is a thin shell.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta, timezone
import json
import logging
import re
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from . import editions_store, recheck, urls
from .bronze_rows import (
    MOVED,
    PENDING,
    WITHDRAWN,
    MatchPayload,
    RawRef,
    schedule_shootout,
)
from .bronze_schema import BRONZE_DATABASE, MATCH_TABLE
from .bronze_writer import TournamentBatch, write_tournament_batch
from .deep_store import client_state_dir
from .core_lists import collect_refs, event_ids as core_event_ids, parse_event_status
from .criterion import targets_literal
from .denominator import DenominatorRow
from .editions import EditionState
from .event_metadata import parse_event_metadata
from .history_report import DEBT_FROM, DEBT_TO, render_live_debt_rows_sql
from .journal import flush_journal, journal_rows
from .trino_manager import extract_pyiceberg_writer, scan_pyiceberg_rows
from .models import (
    AgeClass,
    CapabilityState,
    Competition,
    Edition,
    EntityCapabilities,
    Gender,
    SeasonType,
)
from .parser_common import EspnParseError, espn_day
from .parser_contracts import ScheduleParseState, ScheduleRow, SummaryParseResult
from .raw_store import RawStoreError
from .schedule_parser import (
    STALE_OPEN_STATUSES,
    STATUS_MAP,
    parse_all_scoreboard_day,
    parse_scoreboards,
    stale_open_events,
)
from .summary_parser import parse_summary
from .transport_contracts import (
    AllOriginsBlocked,
    DirectTransportError,
    OriginBlocked,
    HttpStatusError,
    InvalidJsonError,
    ResponseTooLarge,
    RetryExhausted,
)

logger = logging.getLogger(__name__)

LIVE_POOL = "espn_live"
ESPN_WITHDRAWN_ALERT = 8
# The wave is red when more than this share of its tournaments is red.
RED_SHARE = 0.20
# all/scoreboard has no count: exactly this many events means it was cut.
ALL_DAY_LIMIT = 1000
STALE_AFTER = timedelta(days=3)
# A match ends ~2 h after kickoff: a status read before that is not final (#1505).
RECHECK_AFTER = timedelta(hours=2)
# The 00 wave compares the core event list of the last CORE_DAYS ESPN days.
CORE_DAYS = 3
# A manual catch-up window (#1508) spans at most this many days per run.
MAX_WINDOW_DAYS = 14
GREEN = "green"
RED = "red"
_MATCH = f"iceberg.{BRONZE_DATABASE}.{MATCH_TABLE}"
# A request that fails for one match or league is that tournament's error; a
# single 403 (OriginBlocked) is one of them.  Gate closures (AllOriginsBlocked
# — a subclass of OriginBlocked, re-raised first —, LaneClosed,
# DailyCapExceeded) propagate and turn the wave red.
_STATUS_ERRORS = (
    DirectTransportError,
    OriginBlocked,
    EspnParseError,
    HttpStatusError,
    InvalidJsonError,
    ResponseTooLarge,
    RetryExhausted,
)
_ALL_UID = re.compile(r"^s:600~l:(\d+)~e:(\d+)$")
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


# -------------------------------------------------------------------- plan


@dataclass(frozen=True, slots=True)
class TournamentWork:
    """The planned matches and source context of one tournament-season."""

    slug: str
    season_year: int
    event_ids: tuple[int, ...]
    espn_id: int
    name: str
    display_name: str
    start: date
    end: date
    days: tuple[date, ...]
    topup_days: tuple[date, ...] = ()
    # event_id -> WITHDRAWN / MOVED for matches no fetched day lists at their
    # stored day; the MOVED ones found on another day carry the new kickoff.
    presence: Mapping[int, str] = field(default_factory=dict)
    # event_id -> status from core for a match no fetched day lists.
    statuses: Mapping[int, str] = field(default_factory=dict)
    # event_id -> ISO time core answered the status of a match no fetched
    # day lists (``status_checked_at`` of its row).
    checked_at: Mapping[int, str] = field(default_factory=dict)
    # Exact raw identity of core event metadata read by the plan. No response
    # URL is followed; the runner replays these bytes, including on retries.
    metadata: Mapping[int, Mapping[str, str]] = field(default_factory=dict)
    # event_id -> recheck kind (#1506): the Summary is downloaded again.
    rechecks: Mapping[int, str] = field(default_factory=dict)
    # ISO time of the plan with rechecks: a Summary the raw store holds from
    # at or after it was downloaded by an earlier attempt of this wave.
    planned_at: str | None = None
    # Set when planning already failed for this tournament: the mapped task
    # turns it red with this first error, its neighbours still publish.
    error: str | None = None
    types: tuple[SeasonType, ...] = ()

    def context(self) -> tuple[Competition, Edition]:
        edition = Edition(
            self.season_year,
            self.display_name,
            self.start,
            self.end,
            True,
            _UNKNOWN,
            self.types,
        )
        competition = Competition(
            self.espn_id, self.slug, self.name, Gender.MALE, AgeClass.SENIOR, True, (edition,)
        )
        return competition, edition

    def to_xcom(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "slug": self.slug,
            "season_year": self.season_year,
            "event_ids": list(self.event_ids),
            "espn_id": self.espn_id,
            "name": self.name,
            "display_name": self.display_name,
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "days": [day.isoformat() for day in self.days],
            "topup_days": [day.isoformat() for day in self.topup_days],
            "presence": {str(key): value for key, value in sorted(self.presence.items())},
            "statuses": {str(key): value for key, value in sorted(self.statuses.items())},
            "checked_at": {str(key): value for key, value in sorted(self.checked_at.items())},
            "metadata": {str(key): dict(value) for key, value in sorted(self.metadata.items())},
            "rechecks": {str(key): value for key, value in sorted(self.rechecks.items())},
            "planned_at": self.planned_at,
            "error": self.error,
        }
        if self.types:
            payload["types"] = [editions_store._encode_type(item) for item in self.types]
        return payload

    @classmethod
    def from_xcom(cls, value: Mapping[str, Any]) -> "TournamentWork":
        raw_types = value.get("types") or ()
        return cls(
            slug=value["slug"],
            season_year=int(value["season_year"]),
            event_ids=tuple(int(item) for item in value["event_ids"]),
            espn_id=int(value["espn_id"]),
            name=value["name"],
            display_name=value["display_name"],
            start=date.fromisoformat(value["start"]),
            end=date.fromisoformat(value["end"]),
            days=tuple(date.fromisoformat(item) for item in value["days"]),
            topup_days=tuple(date.fromisoformat(item) for item in value["topup_days"]),
            presence={int(key): item for key, item in value["presence"].items()},
            statuses={int(key): item for key, item in value["statuses"].items()},
            checked_at={int(key): item for key, item in value.get("checked_at", {}).items()},
            metadata={int(key): dict(item) for key, item in value.get("metadata", {}).items()},
            rechecks={int(key): item for key, item in value.get("rechecks", {}).items()},
            planned_at=value.get("planned_at"),
            error=value.get("error"),
            types=tuple(editions_store._decode_type(item) for item in raw_types),
        )


class WavePlanError(RuntimeError):
    """Planning already failed for this tournament (a day or its editions)."""


class SummaryFetchError(RuntimeError):
    """A new final's Summary did not download; the match row is written
    without it (pending, a miss of the freshness meter) and the task retries."""


@dataclass(frozen=True, slots=True)
class WavePlan:
    works: tuple[TournamentWork, ...]
    days: tuple[date, ...]
    topup_days: tuple[date, ...]
    status_checks: int
    out_of_season: tuple[str, ...] = ()


def _fetch(client, request: urls.EspnRequest, *, force_refresh: bool):
    return client.fetch_json(
        request.url, request.endpoint, request.params, force_refresh=force_refresh
    )


def _raw_ref(result) -> RawRef:
    return RawRef(result.raw_uri, result.content_hash, datetime.fromisoformat(result.fetched_at))


def _league_day_rows(
    body: bytes, competition: Competition, day: date
) -> list[ScheduleRow]:
    rows: list[ScheduleRow] = []
    for edition in competition.open_editions():
        rows.extend(
            parse_scoreboards(
                body,
                competition=competition,
                edition=edition,
                query_start=day,
                query_end=day,
            )
        )
    return rows


def split_day(
    body: bytes, targets: Mapping[int, Competition], day: date
) -> tuple[dict[str, list[ScheduleRow]], dict[str, str]]:
    """Rows of one ``all/scoreboard`` day per target slug, and parse errors per slug.

    The day parser fails the whole body on one broken event.  When the body
    itself is sound (one root league, an event list, every event bound to a
    league by its ``uid``), each target's events are then parsed on their own:
    only the tournament that owns the broken event is red.  A broken body or
    an event no league owns keeps the whole-day error — nothing can be
    attributed, so nothing is compared.
    """

    try:
        parsed = parse_all_scoreboard_day(body, targets, day)
        return {slug: list(rows) for slug, rows in parsed.items()}, {}
    except EspnParseError as exc:
        whole = exc
    try:
        document = json.loads(body)
    except ValueError:
        raise whole from None
    leagues = document.get("leagues") if isinstance(document, dict) else None
    events = document.get("events") if isinstance(document, dict) else None
    if (
        not isinstance(leagues, list)
        or len(leagues) != 1
        or not isinstance(leagues[0], dict)
        or not isinstance(events, list)
    ):
        raise whole
    groups: dict[int, list[Any]] = {}
    for event in events:
        if isinstance(event, dict) and not event:
            continue  # the parser skips a bare {} too
        uid = event.get("uid") if isinstance(event, dict) else None
        match = _ALL_UID.match(uid) if isinstance(uid, str) else None
        if match is None:
            raise whole
        if int(match.group(1)) in targets:
            groups.setdefault(int(match.group(1)), []).append(event)
    rows: dict[str, list[ScheduleRow]] = {c.slug: [] for c in targets.values()}
    errors: dict[str, str] = {}
    for espn_id, group in groups.items():
        competition = targets[espn_id]
        part = json.dumps({"leagues": [{}], "events": group}).encode()
        try:
            rows[competition.slug] = list(
                parse_all_scoreboard_day(part, {espn_id: competition}, day)[competition.slug]
            )
        except EspnParseError as exc:
            errors[competition.slug] = f"EspnParseError: {exc}"
    logger.warning(
        "all/scoreboard %s parsed per tournament after %s: %d red", day, whole, len(errors)
    )
    return rows, errors


def _day_rows(
    client, targets: Mapping[int, Competition], day: date
) -> tuple[dict[int, ScheduleRow], bool, dict[str, str], datetime]:
    """Rows of one day for every target; tops up by league when ``all`` is cut.

    Returns the rows, whether the day was cut, errors per slug and when the
    ``all`` body was fetched (the moment its statuses were read).
    """

    result = _fetch(client, urls.all_scoreboard_day(day), force_refresh=True)
    checked = _aware(datetime.fromisoformat(result.fetched_at))
    by_slug, errors = split_day(result.body, targets, day)
    rows: dict[int, ScheduleRow] = {}
    for group in by_slug.values():
        rows.update((row.event_id, row) for row in group)
    events = result.json_data.get("events") if isinstance(result.json_data, dict) else None
    if not isinstance(events, list) or len(events) < ALL_DAY_LIMIT:
        return rows, False, errors, checked
    logger.warning(
        "all/scoreboard %s returned %d events: topping up %d leagues",
        day,
        len(events),
        len(targets),
    )
    for competition in sorted(targets.values(), key=lambda item: item.slug):
        try:
            league = _fetch(
                client, urls.league_scoreboard_day(competition.slug, day), force_refresh=True
            )
            rows.update(
                (row.event_id, row) for row in _league_day_rows(league.body, competition, day)
            )
        except AllOriginsBlocked:
            raise
        except _STATUS_ERRORS as exc:
            errors[competition.slug] = f"{type(exc).__name__}: {exc}"
    return rows, True, errors, checked


def _needs_recheck(
    row: ScheduleRow, stored: BronzeMatch, checked_at: datetime | None
) -> bool:
    """A non-final match whose stored status predates kickoff + 2 h, seen after it.

    Written once more so that ``status_checked_at`` shows the status after
    the match should have ended (#1505); afterwards it is past that moment
    and the match stays out of the wave until something changes.
    """

    if row.played_final or checked_at is None:
        return False
    due = _aware(row.kickoff) + RECHECK_AFTER
    return checked_at >= due and (
        stored.status_checked_at is None or stored.status_checked_at < due
    )


def _changed(
    row: ScheduleRow, stored: BronzeMatch | None, checked_at: datetime | None = None
) -> bool:
    if stored is None:
        return True
    if row.played_final and not stored.summary_captured:
        return True
    if _needs_recheck(row, stored, checked_at):
        return True
    home = row.home_score if row.played_final else None
    away = row.away_score if row.played_final else None
    # A shootout the day lists (#1506); parser_version and the rest of
    # extra_json are never a reason to download or write again.
    shootout = schedule_shootout(row) if row.played_final else (None, None)
    return (
        row.status != stored.status
        or row.kickoff != stored.kickoff
        or home != stored.home_score
        or away != stored.away_score
        or (shootout[0] is not None and shootout[0] != stored.home_shootout)
        or (shootout[1] is not None and shootout[1] != stored.away_shootout)
    )


def check_presence(
    client, stored: BronzeMatch
) -> tuple[str | None, str | None, str | None]:
    """``(presence, new status, error)`` of a known match no fetched day lists.

    404 -> WITHDRAWN; any status answer -> MOVED, with the status when it
    differs from the stored one and is in the status map (a played final is
    then written with its Summary).  Any other failure leaves the match
    unmarked and names the error: its tournament is red in the wave.
    """

    request = urls.event_status(stored.competition_slug, stored.event_id)
    try:
        status = parse_event_status(_fetch(client, request, force_refresh=True).json_data)
    except HttpStatusError as exc:
        if exc.status == 404:
            return WITHDRAWN, None, None
        return None, None, f"status of {stored.event_id}: HttpStatusError: {exc}"
    except AllOriginsBlocked:
        raise
    except _STATUS_ERRORS as exc:
        return None, None, f"status of {stored.event_id}: {type(exc).__name__}: {exc}"
    if status not in STATUS_MAP:
        return None, None, f"status of {stored.event_id}: unknown status {status}"
    if status == stored.status:
        return MOVED, None, None
    return MOVED, status, None


def _error_work(
    row: DenominatorRow,
    snapshot: editions_store.EditionsSnapshot,
    days: tuple[date, ...],
    error: str,
) -> TournamentWork:
    states = snapshot.open_of(row.slug)
    year = states[0].year if states else (row.current_season_year or 0)
    return TournamentWork(
        slug=row.slug,
        season_year=year,
        event_ids=(),
        espn_id=row.espn_id,
        name=row.name,
        display_name="-",
        start=days[0],
        end=days[-1],
        days=days,
        error=error,
    )


def _core_missing(
    client,
    competition: Competition,
    first: date,
    last: date,
    known: set[int],
) -> tuple[dict[int, tuple[date, ScheduleRow, datetime]], list[int]]:
    """Events core lists for ESPN days ``first..last`` that ``known`` lacks.

    Each is looked up on its league day (a fresh read): returns the rows
    found ``event_id -> (day, row, fetched_at)`` and the ids no league day
    lists.  Core is the denominator of the freshness meter (R-09): the day
    scoreboard is only what was downloaded.
    """

    slug = competition.slug
    listed = core_event_ids(
        collect_refs(
            lambda page: _fetch(
                client, urls.events_window(slug, first, last, page), force_refresh=True
            ).body,
            f"{slug} core events",
        )
    )
    missing = set(listed) - known
    found: dict[int, tuple[date, ScheduleRow, datetime]] = {}
    day = first
    while missing - set(found) and day <= last:
        result = _fetch(client, urls.league_scoreboard_day(slug, day), force_refresh=True)
        fetched = _aware(datetime.fromisoformat(result.fetched_at))
        for row in _league_day_rows(result.body, competition, day):
            if row.event_id in missing:
                found[row.event_id] = (day, row, fetched)
        day += timedelta(days=1)
    return found, sorted(missing - set(found))


def check_window(
    since: date | None, until: date | None, today: date
) -> tuple[date, date] | None:
    """The manual catch-up window ``(since, until)`` or ``None`` (#1508).

    Both ends or none; ``since <= until <= today`` and at most
    ``MAX_WINDOW_DAYS`` days, so that a mistake never plans a whole year.
    """

    if since is None and until is None:
        return None
    if since is None or until is None:
        raise ValueError("a catch-up window needs both since and until")
    if not since <= until <= today:
        raise ValueError(f"catch-up window {since}..{until}: need since <= until <= {today}")
    if (until - since).days + 1 > MAX_WINDOW_DAYS:
        raise ValueError(
            f"catch-up window {since}..{until}: more than {MAX_WINDOW_DAYS} days"
        )
    return since, until


def plan_wave(
    *,
    client,
    trino,
    rows: Sequence[DenominatorRow],
    state_path: Path,
    now: datetime,
    check_stale: bool,
    check_core: bool = False,
    check_recheck: bool = False,
    since: date | None = None,
    until: date | None = None,
) -> WavePlan:
    """Tournament-seasons with something to write in this wave.

    A tournament whose planning failed (no edition, a broken day, a failed
    top-up) comes back as a work item with ``error``: red in the wave
    summary, without touching its neighbours.  ``check_core`` (the 00 wave)
    adds the events of the core list no day and no bronze row has;
    ``check_recheck`` (the 00 wave) adds the rechecks and the sample (#1506).

    ``since``/``until`` (a manual run, #1508): the days of the plan are that
    window instead of yesterday and today, the core list is compared over
    the window whatever the wave, and there are no rechecks and no stale
    checks — only the catch-up.
    """

    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    today = now.astimezone(timezone.utc).date()
    window = check_window(since, until, today)
    snapshot = editions_store.load_or_refresh(
        state_path,
        client=client,
        rows=rows,
        schedule_terminal=lambda: bronze_edition_terminal(trino),
        now=now,
    )
    targets = target_competitions(rows, snapshot)
    by_slug = {row.slug: row for row in rows}
    if window is None:
        days = (today - timedelta(days=1), today)
    else:
        days = tuple(
            window[0] + timedelta(days=offset)
            for offset in range((window[1] - window[0]).days + 1)
        )
    errors: dict[str, str] = {
        row.slug: "no open edition: " + snapshot.failed.get(row.slug, "core season unknown")
        for row in rows
        if row.espn_id not in targets
    }

    found: dict[int, tuple[date, ScheduleRow]] = {}
    checked: dict[int, datetime] = {}
    topup: list[date] = []
    for day in days:
        day_rows, cut, day_errors, day_checked = _day_rows(client, targets, day)
        for slug, error in day_errors.items():
            errors.setdefault(slug, f"{day.isoformat()}: {error}")
        if cut:
            topup.append(day)
        # The later day wins a match both days list (its status is newer).
        found.update((event_id, (day, row)) for event_id, row in day_rows.items())
        checked.update((event_id, day_checked) for event_id in day_rows)
    stored = {
        match.event_id: match
        for match in bronze_window(trino, days[0] - timedelta(days=1), days[-1] + timedelta(days=1))
    }
    debt: dict[int, BronzeMatch] = {}
    if window is None:
        stored.update((match.event_id, match) for match in bronze_unresolved_moved(trino, now))
        debt = {
            match.event_id: match
            for match in bronze_live_debt(trino, by_slug, now)
        }
        stored.update(debt)
    # Only tournaments whose days were read completely are compared.
    usable = {slug for slug in by_slug if slug not in errors}
    status_errors: dict[str, str] = {}
    core_days: dict[str, set[date]] = {}
    core_added = 0
    out_of_season = []
    if check_core or window is not None:
        first, last = window or (today - timedelta(days=CORE_DAYS - 1), today)
        for competition in sorted(targets.values(), key=lambda item: item.slug):
            # A window is read for every tournament: an event of a season with
            # no open edition is on no parsed day and comes back unlisted (red).
            if competition.slug not in usable:
                continue
            if window is None and not any(
                edition.start_date <= last and edition.end_date >= first
                for edition in competition.open_editions()
            ):
                out_of_season.append(competition.slug)
                continue
            try:
                added, unlisted = _core_missing(
                    client, competition, first, last, set(found) | set(stored)
                )
            except AllOriginsBlocked:
                raise
            except _STATUS_ERRORS as exc:
                status_errors.setdefault(
                    competition.slug, f"core events: {type(exc).__name__}: {exc}"
                )
                continue
            for event_id, (day, row, fetched) in added.items():
                found[event_id] = (day, row)
                checked[event_id] = fetched
                core_days.setdefault(competition.slug, set()).add(day)
            core_added += len(added)
            if unlisted:
                status_errors.setdefault(
                    competition.slug,
                    f"core lists {len(unlisted)} event(s) no league day has: "
                    + ", ".join(str(event_id) for event_id in unlisted[:5]),
                )

    event_ids: dict[tuple[str, int], set[int]] = {}
    presence: dict[int, str] = {}
    statuses: dict[int, str] = {}
    checked_at: dict[int, str] = {}
    metadata: dict[int, dict[str, str]] = {}

    def add(slug: str, year: int, event_id: int) -> None:
        event_ids.setdefault((slug, year), set()).add(event_id)

    for event_id, (day, row) in found.items():
        if row.competition_slug not in usable:
            continue
        known = stored.get(event_id)
        if not _changed(row, known, checked.get(event_id)):
            continue
        if (
            known is not None
            and not row.played_final
            and espn_day(row.kickoff) != espn_day(known.kickoff)
        ):
            presence[event_id] = MOVED
        add(row.competition_slug, row.source_season_year, event_id)

    open_editions = {
        (slug, state.year)
        for slug in usable
        for state in snapshot.open_of(slug)
    }

    absent = [
        match
        for match in stored.values()
        if match.event_id not in found
        and match.competition_slug in usable
        and match.duplicate_of is None
        and (
            match.event_id in debt
            or (
                not match.terminal
                and (
                    espn_day(match.kickoff) in days
                    or (
                        window is None
                        and match.disposition == MOVED
                        and (match.competition_slug, match.season_year) in open_editions
                    )
                )
            )
        )
        and match.disposition != WITHDRAWN
        and (match.disposition != MOVED or match.kickoff <= now or not match.kickoff_confirmed)
    ]
    if check_stale and window is None:
        stale = {
            match.event_id: match
            for match in bronze_stale(trino, now)
            if (match.competition_slug, match.season_year) in open_editions
            and match.disposition != WITHDRAWN
        }
        stale_ids = set(stale_open_events(stale.values(), now, STALE_AFTER))
        absent.extend(
            match
            for event_id, match in sorted(stale.items())
            if event_id in stale_ids and event_id not in found
            and event_id not in {item.event_id for item in absent}
        )
    for match in absent:
        mark, status, error = check_presence(client, match)
        if error is not None:
            logger.warning("ESPN %s: %s", match.competition_slug, error)
            status_errors.setdefault(match.competition_slug, error)
            continue
        if mark is None:
            continue
        effective_status = status or match.status
        retry_final = (
            mark == MOVED
            and match.event_id in debt
            and match.status in STATUS_MAP
            and STATUS_MAP[match.status].played_final
            and effective_status in STATUS_MAP
            and STATUS_MAP[effective_status].played_final
        )
        if retry_final:
            # A final whose earlier Summary did not publish is still debt.
            # Preserve the confirmed status so the absent-row writer retries it.
            status = effective_status
        if mark == MOVED and not retry_final:
            competition = targets[by_slug[match.competition_slug].espn_id]
            edition = next((item for item in competition.editions
                            if item.source_season_year == match.season_year), None)
            if edition is None:
                status_errors.setdefault(match.competition_slug, f"no edition {match.season_year} for moved event")
                continue
            try:
                result = _fetch(client, urls.event_metadata(match.competition_slug, match.event_id),
                                force_refresh=True)
                parse_event_metadata(result.body, competition=competition, edition=edition,
                                     event=match.schedule_row(competition, edition))
            except AllOriginsBlocked:
                raise
            except _STATUS_ERRORS as exc:
                status_errors.setdefault(match.competition_slug, f"metadata of {match.event_id}: {type(exc).__name__}: {exc}")
                continue
            metadata[match.event_id] = dict(uri=result.raw_uri, sha256=result.content_hash,
                                           fetched_at=result.fetched_at)
            checked_at[match.event_id] = _naive(now).isoformat()
        if status is not None:
            statuses[match.event_id] = status
        # A played final carries its Summary disposition, not a presence.
        if status is None or not STATUS_MAP[status].played_final:
            presence[match.event_id] = mark
        add(match.competition_slug, match.season_year, match.event_id)

    rechecks: dict[int, str] = {}
    if check_recheck and window is None:
        for event_id, (slug, year, kind) in sorted(recheck.plan_recheck(trino, now).items()):
            if slug not in usable or snapshot.edition(slug, year) is None:
                logger.info("ESPN %s %s: %s skipped (not a live edition)", slug, event_id, kind)
                continue
            rechecks[event_id] = kind
            add(slug, year, event_id)

    works = [_error_work(by_slug[slug], snapshot, days, error) for slug, error in sorted(errors.items())]
    for (slug, year), ids in sorted(event_ids.items()):
        state = snapshot.edition(slug, year)
        row = by_slug[slug]
        if state is None:
            works.append(_error_work(row, snapshot, days, f"no edition {year} in the cache"))
            continue
        works.append(
            TournamentWork(
                slug=slug,
                season_year=year,
                event_ids=tuple(sorted(ids)),
                espn_id=row.espn_id,
                name=row.name,
                display_name=state.display_name,
                start=state.start,
                end=state.end,
                days=days,
                topup_days=tuple(sorted(set(topup) | core_days.get(slug, set()))),
                presence={key: presence[key] for key in sorted(ids) if key in presence},
                statuses={key: statuses[key] for key in sorted(ids) if key in statuses},
                checked_at={key: checked_at[key] for key in sorted(ids) if key in checked_at},
                metadata={key: metadata[key] for key in sorted(ids) if key in metadata},
                rechecks={key: rechecks[key] for key in sorted(ids) if key in rechecks},
                planned_at=now.isoformat() if any(key in rechecks for key in ids) else None,
                # A failed status check: the planned matches still publish,
                # then the tournament is red with that error.
                error=status_errors.get(slug),
                types=state.types,
            )
        )
    planned = {work.slug for work in works}
    works.extend(
        _error_work(by_slug[slug], snapshot, days, error)
        for slug, error in sorted(status_errors.items())
        if slug not in planned
    )
    logger.info(
        "ESPN wave plan: %d tournament(s) (%d red at planning), %d match(es), "
        "%d status check(s), %d added from core, %d recheck(s), days %s",
        len(works),
        len(errors),
        sum(len(work.event_ids) for work in works),
        len(absent),
        core_added,
        len(rechecks),
        [day.isoformat() for day in days],
    )
    return WavePlan(tuple(works), days, tuple(topup), len(absent), tuple(out_of_season))


# ---------------------------------------------------------------- run


@dataclass(frozen=True, slots=True)
class TournamentOutcome:
    slug: str
    season_year: int
    state: str
    matches: int
    dispositions: Mapping[str, int]
    first_error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "slug": self.slug,
            "season_year": self.season_year,
            "state": self.state,
            "matches": self.matches,
            "dispositions": dict(self.dispositions),
            "first_error": self.first_error,
        }


def failed_outcome(work: TournamentWork, exc: BaseException) -> TournamentOutcome:
    return TournamentOutcome(
        work.slug, work.season_year, RED, 0, {}, f"{type(exc).__name__}: {exc}"
    )


def finish_requests(client, conn, *, run_id: str, task_id: str) -> None:
    """Journal of the task's requests, then the queued raw bodies."""

    if hasattr(client, "flush_attempts"):
        # One MERGE takes minutes on the shared table: a busy lock means another
        # publisher, which (or the next task) sweeps these rows; never queue here.
        client.flush_attempts(conn, blocking=False)
    flush_journal(conn, journal_rows(client.ledger, run_id=run_id, task_id=task_id))
    client.flush()


def _summary_result(client, request: urls.EspnRequest, *, captured: bool):
    if captured:
        # Status changed after capture: the batch carries the full match
        # state, so the stored Summary is read back instead of downloaded.
        try:
            return client.replay_json(request.url, request.endpoint, request.params)
        except RawStoreError:
            pass
    return _fetch(client, request, force_refresh=False)


@dataclass(frozen=True, slots=True)
class _Again:
    """A Summary downloaded (or replayed) again for a captured match (#1506)."""

    summary: SummaryParseResult
    raw: RawRef
    outcome: str
    before: recheck.JournalParts | None
    after: recheck.JournalParts | None
    # False when the body equals the stored one (nothing to journal).
    new_body: bool = True
    # The failed forced download (``failed``): the tournament is red.
    error: str | None = None


def _downloaded_since(client, request: urls.EspnRequest, planned_at: datetime | None):
    """The raw store's body of ``request`` when it was downloaded at or after
    ``planned_at`` (an earlier attempt of this wave), else None."""

    if planned_at is None:
        return None
    try:
        result = client.replay_json(request.url, request.endpoint, request.params)
    except RawStoreError:
        return None
    fetched = datetime.fromisoformat(result.fetched_at)
    if fetched.tzinfo is None:
        fetched = fetched.replace(tzinfo=timezone.utc)
    else:
        fetched = fetched.astimezone(timezone.utc)
    planned_utc = (
        planned_at.replace(tzinfo=timezone.utc)
        if planned_at.tzinfo is None
        else planned_at.astimezone(timezone.utc)
    )
    return result if fetched >= planned_utc else None


def _stored_summary(
    client, known: BronzeMatch, schedule: ScheduleRow, competition: Competition, edition: Edition
) -> SummaryParseResult:
    """The stored Summary of ``known`` parsed again: its exact raw body."""

    body = client.raw_store.load_exact(known.raw_uri, known.raw_sha256)
    return parse_summary(body, competition=competition, edition=edition, event=schedule)


def _summary_again(
    client,
    known: BronzeMatch,
    schedule: ScheduleRow,
    competition: Competition,
    edition: Edition,
    *,
    force: bool,
    planned_at: datetime | None = None,
    stamped: bool = False,
) -> _Again:
    """Summary of a captured match under the "not worse" rule.

    ``force`` (recheck, sample) downloads it once per wave: a body the raw
    store holds from ``planned_at`` on was downloaded by an earlier attempt
    and is replayed instead; a recheck ``stamped`` by an earlier attempt
    without such a body is that attempt's failed download, not repeated.  A
    failed download keeps the stored parse (``failed``, the tournament is
    red).  Otherwise (a status change) the stored body is replayed as before.
    A new body is compared, parsed, with the stored one: a poorer answer
    keeps the stored parse and its raw body.
    """

    def failed(error: str) -> _Again:
        logger.warning("ESPN recheck of %s failed: %s", known.event_id, error)
        old = _stored_summary(client, known, schedule, competition, edition)
        return _Again(
            old, known.raw_ref(), recheck.FAILED, recheck.summary_parts(old), None, error=error
        )

    request = urls.summary(known.competition_slug, known.event_id)
    if force:
        result = _downloaded_since(client, request, planned_at)
        if result is None and stamped:
            return failed("download failed in an earlier attempt of this wave")
        if result is None:
            try:
                result = _fetch(client, request, force_refresh=True)
            except AllOriginsBlocked:
                raise
            except _STATUS_ERRORS as exc:
                return failed(f"{type(exc).__name__}: {exc}")
    else:
        result = _summary_result(client, request, captured=True)
    new = parse_summary(result.body, competition=competition, edition=edition, event=schedule)
    if result.content_hash == known.raw_sha256:
        parts = recheck.summary_parts(new)
        return _Again(new, _raw_ref(result), recheck.SAME, parts, parts, new_body=False)
    old = _stored_summary(client, known, schedule, competition, edition)
    before, after, outcome = recheck.compare_summaries(old, new)
    if outcome == recheck.DOWNGRADE_REJECTED:
        logger.warning(
            "ESPN %s %s: downgrade rejected, stored Summary kept: %s -> %s",
            known.competition_slug,
            known.event_id,
            before,
            after,
        )
        return _Again(old, known.raw_ref(), outcome, before, after)
    return _Again(new, _raw_ref(result), outcome, before, after)


def _header_scores(body: bytes) -> tuple[int, int] | None:
    """Home and away score from a Summary header; None when it has none."""

    try:
        header = json.loads(body)["header"]["competitions"][0]["competitors"]
        sides: dict[str, int] = {}
        for side in header:
            raw_score = side["score"]
            if isinstance(raw_score, bool):
                return None
            parsed = int(raw_score)
            if parsed < 0 or (isinstance(raw_score, float) and not raw_score.is_integer()):
                return None
            sides[side["homeAway"]] = parsed
        return sides["home"], sides["away"]
    except (KeyError, IndexError, TypeError, ValueError):
        return None


def _absent_payload(
    client,
    work: TournamentWork,
    known: BronzeMatch,
    competition: Competition,
    edition: Edition,
    *,
    presence: str | None,
) -> MatchPayload:
    """Payload of a match no fetched day lists, rebuilt from its bronze row.

    A core status that is a played final (a stuck POSTPONED match played on
    another day) is written with its Summary: the score comes from the
    Summary header, since no day lists the match.
    """

    checked = work.checked_at.get(known.event_id)
    status_checked_at = (
        datetime.fromisoformat(checked) if checked is not None else known.status_checked_at
    )
    status = work.statuses.get(known.event_id)
    metadata = work.metadata.get(known.event_id)
    raw = known.raw_ref()
    event_metadata = None
    if metadata is not None:
        body = client.raw_store.load_exact(metadata['uri'], metadata['sha256'])
        event_metadata = parse_event_metadata(body, competition=competition, edition=edition,
                                              event=known.schedule_row(competition, edition))
        raw = RawRef(metadata['uri'], metadata['sha256'], datetime.fromisoformat(metadata['fetched_at']))
    def schedule_row(**changes):
        schedule = known.schedule_row(competition, edition, **changes)
        return event_metadata.apply(schedule) if event_metadata is not None else schedule
    if status is not None and STATUS_MAP[status].played_final:
        result = _fetch(client, urls.summary(work.slug, known.event_id), force_refresh=False)
        scores = _header_scores(result.body)
        if scores is not None:
            schedule = schedule_row(status=status, scores=scores)
            parsed = parse_summary(
                result.body, competition=competition, edition=edition, event=schedule
            )
            return known.carried(
                MatchPayload(
                    schedule, parsed, _raw_ref(result), status_checked_at=status_checked_at
                )
            )
        logger.warning("ESPN %s: final without a header score, kept as moved", known.event_id)
        status, presence = None, MOVED
    schedule = schedule_row(status=status)
    return known.carried(
        MatchPayload(
            schedule, None, raw, presence, status_checked_at=status_checked_at
        )
    )


@dataclass(slots=True)
class PreparedTournament:
    """Bronze rows and decisions that become reportable after publication."""

    batch: TournamentBatch
    journal: list[dict[str, Any]]
    outcome: TournamentOutcome
    error: Exception | None


def run_tournament(
    work: TournamentWork, *, client, trino, conn, run_id: str, task_id: str
) -> TournamentOutcome:
    """Write the planned matches of one tournament-season as one batch.

    Network and write errors raise (the task retries, then the tournament is
    red); Summary shapes never raise — they are dispositions.  A new final
    whose Summary does not download is written without it (pending) before
    ``SummaryFetchError`` is raised, so the match stays in the denominator of
    the freshness meter (#1505).  A repeated Summary of a captured match
    (recheck, sample, status change) goes through the "not worse" rule and
    the recheck journal (#1506); a failed forced download keeps the stored
    parse and makes the tournament red, and a retry or a rerun never
    downloads a journalled recheck or sample again.
    """

    if hasattr(client, "attempt_journal"):
        client.run_id, client.task_id = run_id, task_id
    if work.error is not None and not work.event_ids:
        raise WavePlanError(work.error)
    failure: BaseException | None = None
    try:
        prepared = prepare_tournament(work, client=client, trino=trino, run_id=run_id)
        client.flush()
        write_tournament_batch(prepared.batch, trino=trino, state_dir=client_state_dir(client))
        if prepared.journal:
            recheck.flush_rechecks(conn, prepared.journal)
    except BaseException as exc:
        failure = exc
        raise
    finally:
        try:
            finish_requests(client, conn, run_id=run_id, task_id=task_id)
        except Exception:
            if failure is None:
                raise
            logger.exception("ESPN request journal of %s not written", work.slug)
    if prepared.error is not None:
        raise prepared.error
    return prepared.outcome


def prepare_tournament(
    work: TournamentWork, *, client, trino, run_id: str,
    stored: Mapping[int, BronzeMatch] | None = None,
    done: Mapping[int, str] | None = None,
) -> PreparedTournament:
    """Build the edition's replacement rows and the decisions that depend on them."""
    if work.error is not None and not work.event_ids:
        raise WavePlanError(work.error)
    competition, edition = work.context()
    targets = {competition.espn_id: competition}
    rows: dict[int, tuple[ScheduleRow, RawRef]] = {}
    for day in work.days:
        result = _fetch(client, urls.all_scoreboard_day(day), force_refresh=False)
        by_slug, errors = split_day(result.body, targets, day)
        if work.slug in errors:
            raise EspnParseError(errors[work.slug])
        for row in by_slug[work.slug]:
            rows[row.event_id] = (row, _raw_ref(result))
    for day in work.topup_days:
        result = _fetch(
            client, urls.league_scoreboard_day(work.slug, day), force_refresh=False
        )
        for row in _league_day_rows(result.body, competition, day):
            rows[row.event_id] = (row, _raw_ref(result))
    if stored is None:
        stored = bronze_matches(trino, work.slug, work.season_year, work.event_ids)
    if done is None:
        done = recheck.journalled(trino, work.slug, work.season_year, work.rechecks)
    planned_at = datetime.fromisoformat(work.planned_at) if work.planned_at else None

    payloads: list[MatchPayload] = []
    summary_errors: list[str] = []
    journal: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)

    def note(event_id: int, kind: str, again: _Again) -> None:
        journal.append(
            recheck.recheck_row(
                checked_at=now,
                run_id=run_id,
                slug=work.slug,
                season_year=work.season_year,
                event_id=event_id,
                kind=kind,
                before=again.before,
                after=again.after,
                outcome=again.outcome,
            )
        )

    for event_id in work.event_ids:
        presence = work.presence.get(event_id)
        known = stored.get(event_id)
        found = rows.get(event_id)
        if found is not None and found[0].source_season_year != work.season_year:
            found = None
        kind = work.rechecks.get(event_id)
        if kind is not None and event_id in done:
            if done[event_id] == recheck.FAILED:
                # The failure stays the tournament's on every retry.
                summary_errors.append(
                    f"{kind} of {event_id}: failed in an earlier attempt of this wave"
                )
            if (
                presence is None
                and event_id not in work.statuses
                and (found is None or not _changed(found[0], known, found[1].fetched_at))
            ):
                continue  # The journalled attempt already covered this day state.
            kind = None
        if (
            kind is not None
            and known is not None
            and known.summary_captured
            and (found is None or found[0].played_final)
        ):
            if found is not None:
                schedule, checked = found[0], found[1].fetched_at
            else:
                schedule = known.schedule_row(competition, edition)
                checked = known.status_checked_at
            again = _summary_again(
                client,
                known,
                schedule,
                competition,
                edition,
                force=True,
                planned_at=planned_at,
                stamped=kind == recheck.RECHECK and known.rechecked_at is not None,
            )
            note(event_id, kind, again)
            if again.error is not None:
                summary_errors.append(f"{kind} of {event_id}: {again.error}")
            payloads.append(
                known.carried(
                    MatchPayload(
                        schedule,
                        again.summary,
                        again.raw,
                        status_checked_at=checked,
                        rechecked_at=now if kind == recheck.RECHECK else None,
                    )
                )
            )
            continue
        if found is None:
            if known is None:
                raise LookupError(f"event {event_id}: neither a day nor bronze has it")
            payloads.append(
                _absent_payload(
                    client, work, known, competition, edition, presence=presence
                )
            )
            continue
        schedule, raw = found
        if not schedule.played_final:
            payload = MatchPayload(
                schedule, None, raw, presence, status_checked_at=raw.fetched_at
            )
        else:
            captured = known is not None and known.summary_captured
            if captured:
                # Written without it, the match would lose its children:
                # a failure raises.
                again = _summary_again(
                    client, known, schedule, competition, edition, force=False
                )
                if again.new_body:
                    note(event_id, recheck.REFRESH, again)
                payloads.append(
                    known.carried(
                        MatchPayload(
                            schedule,
                            again.summary,
                            again.raw,
                            status_checked_at=raw.fetched_at,
                        )
                    )
                )
                continue
            try:
                result = _fetch(client, urls.summary(work.slug, event_id), force_refresh=False)
            except AllOriginsBlocked:
                raise
            except _STATUS_ERRORS as exc:
                # The match is the failure unit (#1505): its row lands
                # without Summary (pending), so the meter counts it as a
                # miss instead of losing it from the denominator.
                summary_errors.append(f"summary of {event_id}: {type(exc).__name__}: {exc}")
                payload = MatchPayload(
                    schedule, None, raw, presence, status_checked_at=raw.fetched_at
                )
            else:
                parsed = parse_summary(
                    result.body, competition=competition, edition=edition, event=schedule
                )
                payload = MatchPayload(
                    schedule, parsed, _raw_ref(result), status_checked_at=raw.fetched_at
                )
        payloads.append(known.carried(payload) if known is not None else payload)

    error = None
    if work.error is not None:
        error = WavePlanError(work.error)
    elif summary_errors:
        error = SummaryFetchError(
            f"{len(summary_errors)} Summary download(s) failed, first: {summary_errors[0]}"
        )
    dispositions = Counter(
        payload.summary.disposition.value if payload.summary is not None else payload.presence
        for payload in payloads
        if payload.summary is not None or payload.presence is not None
    )
    outcome = TournamentOutcome(
        work.slug, work.season_year, GREEN if error is None else RED,
        len(payloads), dict(sorted(dispositions.items())),
        None if error is None else f"{type(error).__name__}: {error}",
    )
    return PreparedTournament(
        TournamentBatch(work.slug, work.season_year, payloads), journal, outcome, error
    )


# ---------------------------------------------------------------- summary


@dataclass(frozen=True, slots=True)
class WaveSummary:
    tournaments: int
    red_tournaments: int
    red: bool
    reason: str | None
    withdrawn_count: int
    moved_count: int
    warnings: tuple[str, ...]
    table: tuple[str, ...]
    duration_s: float | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "tournaments": self.tournaments,
            "red_tournaments": self.red_tournaments,
            "red": self.red,
            "reason": self.reason,
            "withdrawn_count": self.withdrawn_count,
            "moved_count": self.moved_count,
            "warnings": list(self.warnings),
            "table": list(self.table),
            "duration_s": self.duration_s,
        }


def summarize_wave(
    outcomes: Sequence[Mapping[str, Any]],
    failed: Sequence[str],
    *,
    plan_error: str | None = None,
    duration_s: float | None = None,
) -> WaveSummary:
    """Tournament -> state -> first error; the wave is red only when the plan
    failed or more than ``RED_SHARE`` of its tournaments are red.

    ``failed`` names mapped tasks that ended without an outcome.
    """

    table = [
        f"{item['slug']}:{item['season_year']} -> {item['state']} -> "
        f"{item.get('first_error') or '-'}"
        for item in outcomes
    ] + [f"{name} -> {RED} -> task ended without an outcome" for name in failed]
    total = len(outcomes) + len(failed)
    red_count = sum(item["state"] == RED for item in outcomes) + len(failed)
    withdrawn = sum(int(item.get("dispositions", {}).get(WITHDRAWN, 0)) for item in outcomes)
    moved = sum(int(item.get("dispositions", {}).get(MOVED, 0)) for item in outcomes)
    warnings = []
    if withdrawn > ESPN_WITHDRAWN_ALERT:
        warnings.append(
            f"{withdrawn} withdrawn matches in one wave (alert above {ESPN_WITHDRAWN_ALERT})"
        )
    if plan_error is not None:
        reason: str | None = f"plan_wave: {plan_error}"
    elif total and red_count / total > RED_SHARE:
        reason = f"{red_count} of {total} tournaments red (> {RED_SHARE:.0%})"
    else:
        reason = None
    return WaveSummary(
        tournaments=total,
        red_tournaments=red_count,
        red=reason is not None,
        reason=reason,
        withdrawn_count=withdrawn,
        moved_count=moved,
        warnings=tuple(warnings),
        table=tuple(table),
        duration_s=duration_s,
    )


__all__ = [
    "ALL_DAY_LIMIT",
    "BronzeMatch",
    "ESPN_WITHDRAWN_ALERT",
    "LIVE_POOL",
    "RED_SHARE",
    "SummaryFetchError",
    "TournamentOutcome",
    "TournamentWork",
    "WavePlan",
    "WavePlanError",
    "WaveSummary",
    "build_competition",
    "check_presence",
    "check_window",
    "failed_outcome",
    "finish_requests",
    "live_rows",
    "plan_wave",
    "run_tournament",
    "split_day",
    "summarize_wave",
    "target_competitions",
]
