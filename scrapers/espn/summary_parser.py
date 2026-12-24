"""One-pass offline ESPN Summary normalization."""

from __future__ import annotations

from datetime import date
from typing import Any, Mapping

from .models import Competition, Edition
from .parser_common import (
    EspnParseError,
    canonical_json,
    decode_object,
    native_id,
    optional_bool,
    optional_nonnegative_int,
    optional_string,
    required_list,
    required_mapping,
    required_string,
    unknown_fields,
)
from .parser_contracts import (
    EntityParseState,
    PARSER_VERSION,
    ScheduleRow,
    SummaryDisposition,
    SummaryParseResult,
)
from .summary_sections import (
    LINEUP_STAT_NAME_MAP,
    MATCHSHEET_STAT_NAME_MAP,
    _Anomalies,
    _SourceMalformed,
    _count,
    _events,
    _lineup,
    _matchsheet,
    _optional_number,
    _team_blocks,
)

# Summary blocks ESPN sends that are neither parsed nor kept (grill decision 3).
_DROPPED_BLOCKS = (
    "news",
    "article",
    "videos",
    "odds",
    "pickcenter",
    "lastFiveGames",
    "seasonseries",
    "standings",
    "broadcasts",
    "leaders",
)


def _validate_context(
    competition: Competition, edition: Edition, event: ScheduleRow
) -> None:
    # The context only names the match and its season; a mismatch is a caller
    # bug, not a source shape.
    if not isinstance(competition, Competition) or not isinstance(edition, Edition):
        raise TypeError("competition and edition must be registry models")
    if not isinstance(event, ScheduleRow):
        raise TypeError("event must be a normalized ScheduleRow")
    if (
        event.competition_id != competition.espn_id
        or event.source_season_year != edition.source_season_year
        or event.scope_id != competition.scope_id(edition)
    ):
        raise ValueError("Summary parser context does not match schedule scope")



def _linescore_period(value: Any, field: str) -> int | None:
    """One period score from competitor.linescores; ESPN uses -1 when unrecorded (#2281)."""

    raw = value.get("value", value.get("displayValue")) if isinstance(value, Mapping) else value
    if (
        (type(raw) is int and raw == -1)
        or (isinstance(raw, float) and raw == -1.0)
        or (isinstance(raw, str) and raw.strip() == "-1")
    ):
        return None
    return _count(value, field)


def _linescores(competitor: Mapping[str, Any], field: str) -> tuple[int | None, ...]:
    if competitor.get("linescores") is None:
        return None, None, None
    periods = [
        _linescore_period(item, f"{field}.linescores[{index}]")
        for index, item in enumerate(
            required_list(competitor["linescores"], f"{field}.linescores")
        )
    ]
    first = periods[0] if periods else None
    second = periods[1] if len(periods) > 1 else None
    extra = [value for value in periods[2:] if value is not None]
    return first, second, sum(extra) if extra else None


def _header_sides(
    payload: Mapping[str, Any], event: ScheduleRow
) -> tuple[
    dict[int, tuple[str, str]], dict[int, dict[str, Any]], int | None, dict[str, Any]
]:
    header = required_mapping(payload.get("header"), "summary.header")
    header_id = native_id(header.get("id"), "summary.header.id")
    if header_id != event.event_id:
        raise _SourceMalformed("summary.header.id does not match schedule event_id")
    competitions = required_list(
        header.get("competitions"), "summary.header.competitions"
    )
    if len(competitions) != 1:
        raise _SourceMalformed("summary.header must have exactly one competition")
    header_competition = required_mapping(
        competitions[0], "summary.header.competitions[0]"
    )
    competitors = required_list(
        header_competition.get("competitors"),
        "summary.header.competitions[0].competitors",
    )
    if len(competitors) != 2:
        raise _SourceMalformed("Summary header must have exactly two competitors")
    by_team: dict[int, tuple[str, str]] = {}
    by_side: dict[str, int] = {}
    side_facts: dict[int, dict[str, Any]] = {}
    nested_extras: dict[str, Any] = {}
    for index, raw_competitor in enumerate(competitors):
        field = f"summary.header.competitors[{index}]"
        competitor = required_mapping(raw_competitor, field)
        home_away = required_string(competitor.get("homeAway"), f"{field}.homeAway")
        if home_away not in {"home", "away"} or home_away in by_side:
            raise _SourceMalformed(
                "Summary header must have unique home and away sides"
            )
        team = required_mapping(competitor.get("team"), f"{field}.team")
        team_id = native_id(team.get("id"), f"{field}.team.id")
        team_name = required_string(
            team.get("displayName"), f"{field}.team.displayName"
        )
        if team_id in by_team:
            raise _SourceMalformed("Summary header team IDs must be distinct")
        by_team[team_id] = (home_away, team_name)
        by_side[home_away] = team_id
        score_h1, score_h2, score_et = _linescores(competitor, field)
        side_facts[team_id] = {
            "score_h1": score_h1,
            "score_h2": score_h2,
            "score_et": score_et,
            "shootout_score": _count(
                competitor.get("shootoutScore"), f"{field}.shootoutScore"
            ),
            "aggregate_score": _count(
                competitor.get("aggregateScore"), f"{field}.aggregateScore"
            ),
            "advance": optional_bool(competitor.get("advance"), f"{field}.advance"),
        }
        competitor_extra = unknown_fields(
            competitor,
            (
                "homeAway",
                "team",
                "score",
                "linescores",
                "shootoutScore",
                "aggregateScore",
                "advance",
            ),
        )
        team_extra = unknown_fields(team, ("id", "displayName"))
        if competitor_extra or team_extra:
            nested_extras[home_away] = {
                key: value
                for key, value in (
                    ("competitor", competitor_extra),
                    ("team", team_extra),
                )
                if value
            }
    expected = {event.home_team_id: "home", event.away_team_id: "away"}
    if {team_id: side for team_id, (side, _) in by_team.items()} != expected:
        raise _SourceMalformed("Summary header teams/homeAway do not match schedule")
    leg = _count(header_competition.get("leg"), "summary.header.competitions[0].leg")
    competition_extra = unknown_fields(
        header_competition, ("date", "competitors", "id", "status", "venue", "leg")
    )
    if competition_extra:
        nested_extras["competition"] = competition_extra
    return by_team, side_facts, leg, nested_extras



def _parse_game_info(
    payload: Mapping[str, Any],
) -> tuple[
    int | None, str | None, int | None, str | None, str | None, dict[str, Any]
]:
    """Venue, attendance and the referee; no gameInfo -> all NULL."""

    if "gameInfo" not in payload or payload["gameInfo"] is None:
        return None, None, None, None, None, {}
    info = required_mapping(payload["gameInfo"], "summary.gameInfo")
    venue_id: int | None = None
    venue_name: str | None = None
    venue_extra: dict[str, Any] = {}
    if "venue" in info and info["venue"] is not None:
        # The Summary venue wins over the schedule one: it is the later fetch.
        venue = required_mapping(info["venue"], "summary.gameInfo.venue")
        if "id" in venue and venue["id"] is not None:
            venue_id = native_id(venue["id"], "summary.gameInfo.venue.id")
        venue_name = optional_string(
            venue.get("fullName"), "summary.gameInfo.venue.fullName"
        )
        venue_extra = unknown_fields(venue, ("id", "fullName"))
    # ESPN answers 0 when it does not know the attendance.
    attendance = (
        optional_nonnegative_int(info.get("attendance"), "summary.gameInfo.attendance")
        or None
    )
    raw_officials = info.get("officials", [])
    officials = [
        required_mapping(raw, f"summary.gameInfo.officials[{index}]")
        for index, raw in enumerate(
            required_list(raw_officials, "summary.gameInfo.officials")
        )
    ]
    # The complete source list, kept verbatim for the Bronze cell (#2108).
    officials_json = canonical_json(raw_officials) if officials else None
    labelled: list[int] = []
    for index, official in enumerate(officials):
        if official.get("position") is None:
            # ESPN commonly emits fourth/reserve officials without a role.
            continue
        position = required_mapping(
            official["position"], f"summary.gameInfo.officials[{index}].position"
        )
        label = position.get("name", position.get("displayName"))
        if isinstance(label, str) and label.strip().upper() in {
            "REFEREE",
            "MATCH REFEREE",
        }:
            labelled.append(index)
    # The referee is the official ordered first (eng.1 2010 lists the same
    # referee three times, order 1-3), else the first one labelled Referee.
    referee_index = next(
        (index for index, row in enumerate(officials) if row.get("order") == 1),
        labelled[0] if labelled else None,
    )
    referee_name: str | None = None
    official_extras: list[dict[str, Any]] = []
    for index, official in enumerate(officials):
        if index != referee_index:
            official_extras.append(dict(official))
            continue
        field = f"summary.gameInfo.officials[{index}]"
        referee_name = optional_string(
            official.get("fullName", official.get("displayName")), f"{field}.fullName"
        )
        extra = unknown_fields(
            official, ("fullName", "displayName", "order", "position")
        )
        if isinstance(official.get("position"), Mapping):
            position_extra = unknown_fields(
                official["position"], ("name", "displayName")
            )
            if position_extra:
                extra["position"] = position_extra
        official_extras.append(extra)
    extra = unknown_fields(info, ("venue", "attendance", "officials"))
    if venue_extra:
        extra["venue"] = venue_extra
    if any(official_extras):
        extra["officials"] = official_extras
    return venue_id, venue_name, attendance, referee_name, officials_json, extra


def _season_context(
    payload: Mapping[str, Any], edition: Edition
) -> tuple[int | None, str | None, str | None, str | None, date, date]:
    """Season type, stage slug and group of the match; nothing is guessed.

    ``header.season.type`` is a native integer id or an embedded object with
    an optional ``name`` whose value is read from its ``id`` or, when ESPN
    omits it, from its raw ``type``; the raw value stays the Bronze
    ``season_type_id`` even though it is the core ``type`` (e.g. 13502), not
    the stage id (e.g. 1) (#2108).  A missing name or slug is matched in
    ``edition.types`` first by ``source_type_id``, then — legacy — by the
    stage id; raw values win over the core ones.  The window is always the
    edition window (#2108): the per-SeasonType dates would shrink the shared
    2025/26 window on a knockout stage.  Absent pieces stay None.
    """

    header = payload["header"]
    season_id: int | None = None
    season_name: str | None = None
    stage_slug: str | None = None
    season = header.get("season")
    if season is not None:
        season = required_mapping(season, "summary.header.season")
        raw_type = season.get("type")
        if isinstance(raw_type, Mapping):
            raw_id = raw_type.get("id")
            if raw_id is None:
                raw_id = raw_type.get("type")
            season_id = (
                native_id(raw_id, "summary.header.season.type.id")
                if raw_id is not None
                else None
            )
            season_name = optional_string(
                raw_type.get("name"), "summary.header.season.type.name"
            )
        elif type(raw_type) is int:
            season_id = native_id(raw_type, "summary.header.season.type")
        elif raw_type is not None:
            raise _SourceMalformed(
                "summary.header.season.type must be a native id or an object"
            )
        if season_id is not None:
            matched = next(
                (item for item in edition.types if item.source_type_id == season_id),
                None,
            )
            if matched is None:
                matched = next(
                    (item for item in edition.types if item.id == season_id), None
                )
            if matched is not None:
                if season_name is None:
                    season_name = matched.name
                if stage_slug is None:
                    stage_slug = matched.slug
        stage_slug = (
            optional_string(season.get("slug"), "summary.header.season.slug")
            or stage_slug
        )
    competition = required_mapping(
        required_list(header.get("competitions"), "summary.header.competitions")[0],
        "summary.header.competitions[0]",
    )
    group_name = optional_string(
        competition.get("altGameNote"),
        "summary.header.competitions[0].altGameNote",
    )
    return season_id, season_name, stage_slug, group_name, edition.start_date, edition.end_date



def parse_summary(
    raw: bytes,
    *,
    competition: Competition,
    edition: Edition,
    event: ScheduleRow,
) -> SummaryParseResult:
    """Decode one Summary once; every answer gets exactly one disposition.

    No response shape raises: an unreadable one becomes ``SOURCE_MALFORMED``
    with its reason, so the neighbouring matches of the scope still publish.
    ``TypeError``/``ValueError`` remain for caller bugs (wrong argument types
    or a context from another scope).
    """
    _validate_context(competition, edition, event)
    anomalies = _Anomalies()
    try:
        payload = decode_object(raw, "Summary")
        by_team, side_facts, leg, header_nested_extra = _header_sides(payload, event)
        rosters = (
            _team_blocks(payload["rosters"], "summary.rosters", by_team)
            if "rosters" in payload
            else {}
        )
        game_info = _parse_game_info(payload)
        season_context = _season_context(payload, edition)
        lineup, lineup_state = _lineup(
            payload,
            competition=competition,
            edition=edition,
            event=event,
            blocks=rosters,
            by_team=by_team,
            anomalies=anomalies,
        )
        matchsheet, matchsheet_state = _matchsheet(
            payload,
            competition=competition,
            edition=edition,
            event=event,
            by_team=by_team,
            rosters=rosters,
            side_facts=side_facts,
            leg=leg,
            game_info=game_info,
            anomalies=anomalies,
        )
        events = _events(payload, event.event_id)
        extras: dict[str, Any] = {}
        header_extra = unknown_fields(
            payload["header"], ("id", "competitions", "season", "week", "league")
        )
        if header_extra:
            extras["header"] = header_extra
        if header_nested_extra:
            extras["headerSections"] = header_nested_extra
        boxscore_extra = unknown_fields(payload.get("boxscore", {}), ("teams",))
        if boxscore_extra:
            extras["boxscore"] = boxscore_extra
        roster_extras = {
            str(team_id): unknown_fields(
                block, ("homeAway", "team", "roster", "formation")
            )
            for team_id, (_, _, block) in rosters.items()
        }
        if any(roster_extras.values()):
            extras["rosters"] = {k: v for k, v in roster_extras.items() if v}
        if game_info[-1]:
            extras["gameInfo"] = game_info[-1]
        extra_json = canonical_json(extras)
    except (EspnParseError, ValueError, ArithmeticError, RecursionError) as exc:
        # Everything in this block is driven by the response content: a JSON
        # number too large for float, too many digits or nesting too deep is
        # a malformed source as well.  The raw body stays in the raw store;
        # nothing of it is published.
        return SummaryParseResult(
            event_id=event.event_id,
            lineup=(),
            matchsheet=(),
            lineup_state=EntityParseState.MALFORMED,
            matchsheet_state=EntityParseState.MALFORMED,
            parser_version=PARSER_VERSION,
            extra_json="{}",
            disposition=SummaryDisposition.SOURCE_MALFORMED,
            reason=(
                str(exc)
                if isinstance(exc, EspnParseError)
                else f"{type(exc).__name__}: {exc}"
            ),
            anomalies=(),
            events=(),
            advance_team_id=None,
        )
    if (
        lineup_state is EntityParseState.VALID_EMPTY
        and matchsheet_state is EntityParseState.VALID_EMPTY
    ):
        disposition = SummaryDisposition.VALID_EMPTY
    elif anomalies.classes:
        disposition = SummaryDisposition.LINEUP_ANOMALY
    else:
        disposition = SummaryDisposition.CAPTURED
    advancing = [team_id for team_id, facts in side_facts.items() if facts["advance"]]
    return SummaryParseResult(
        event_id=event.event_id,
        lineup=lineup,
        matchsheet=matchsheet,
        lineup_state=lineup_state,
        matchsheet_state=matchsheet_state,
        parser_version=PARSER_VERSION,
        extra_json=extra_json,
        disposition=disposition,
        reason=None,
        anomalies=tuple(sorted(anomalies.classes)),
        events=events,
        advance_team_id=advancing[0] if len(advancing) == 1 else None,
        season_type_id=season_context[0],
        season_type_name=season_context[1],
        stage_slug=season_context[2],
        group_name=season_context[3],
        season_start_date=season_context[4],
        season_end_date=season_context[5],
        officials_json=game_info[4],
    )
