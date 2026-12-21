"""Wave planning (scoreboard days, absent-match metadata, core top-up, rechecks)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

from . import editions_store, recheck, urls
from .bronze_rows import MOVED, WITHDRAWN, RawRef, schedule_shootout
from .core_lists import collect_refs, event_ids as core_event_ids, parse_event_status
from .denominator import DenominatorRow
from .event_metadata import parse_event_metadata
from .models import AgeClass, Competition, Edition, Gender, SeasonType
from .parser_common import EspnParseError, espn_day
from .parser_contracts import ScheduleRow
from .schedule_parser import (
    STATUS_MAP,
    parse_all_scoreboard_day,
    parse_scoreboards,
    stale_open_events,
)
from .transport_contracts import (
    AllOriginsBlocked,
    DirectTransportError,
    HttpStatusError,
    InvalidJsonError,
    OriginBlocked,
    ResponseTooLarge,
    RetryExhausted,
)
from .wave_bronze import (
    STALE_AFTER,
    _UNKNOWN,
    _aware,
    _naive,
    BronzeMatch,
    bronze_edition_terminal,
    bronze_live_debt,
    bronze_stale,
    bronze_unresolved_moved,
    bronze_window,
    target_competitions,
)

logger = logging.getLogger(__name__)

# all/scoreboard has no count: exactly this many events means it was cut.
ALL_DAY_LIMIT = 1000
# A match ends ~2 h after kickoff: a status read before that is not final (#1505).
RECHECK_AFTER = timedelta(hours=2)
# The 00 wave compares the core event list of the last CORE_DAYS ESPN days.
CORE_DAYS = 3
# A manual catch-up window (#1508) spans at most this many days per run.
MAX_WINDOW_DAYS = 14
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
