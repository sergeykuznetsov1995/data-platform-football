"""Scope-level native Understat extraction service."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
import logging
from typing import Any, Iterator, Mapping, Optional

import pandas as pd

from .catalog import (
    LEAGUE_BY_CANONICAL,
    UnderstatCatalog,
    UnderstatScope,
    current_source_season_id,
    season_slug as make_season_slug,
)
from .cache_state import CacheState, digest
from .client import UnderstatClient
from .client import UnderstatHTTPError
from .client import (
    UnderstatPayloadError,
    league_cache_name,
    match_cache_name,
    save_schema_drift_payload,
    team_cache_name,
)
from .closed_check import league_payload_hashes
from .parsers import (
    TEAM_BREAKDOWN_DIMENSIONS,
    UnderstatSchemaDrift,
    _integer,
    parse_match_payload,
    parse_player_season_stats,
    parse_schedule,
    parse_team_match_stats,
    parse_team_payload,
    validate_league_payload,
    validate_match_payload,
    validate_team_payload,
)


logger = logging.getLogger(__name__)


def _concat(frames: list[pd.DataFrame], empty: pd.DataFrame) -> pd.DataFrame:
    populated = [frame for frame in frames if not frame.empty]
    if not populated:
        return empty.copy()
    return pd.concat(populated, ignore_index=True).convert_dtypes()


def _match_payload_is_complete(payload: Mapping[str, Any]) -> bool:
    rosters = payload.get("rosters")
    return (isinstance(rosters, Mapping)
            and all(isinstance(rosters.get(side), (list, Mapping)) and rosters[side]
                    for side in ("h", "a"))
            and _match_payload_has_rows({"shots": payload.get("shots")}))


def _team_payload_is_complete(payload: Mapping[str, Any]) -> bool:
    statistics = payload.get("statistics")
    return (bool(payload.get("players")) and isinstance(statistics, Mapping)
            and set(statistics) == TEAM_BREAKDOWN_DIMENSIONS
            and all(isinstance(categories, Mapping) and categories
                    for categories in statistics.values()))


def _match_payload_has_rows(payload: Mapping[str, Any]) -> bool:
    """Whether an HTTP-200 match envelope contains usable source records."""

    for block_name in ("shots", "rosters"):
        block = payload.get(block_name)
        if not isinstance(block, Mapping):
            continue
        for side in ("h", "a"):
            records = block.get(side)
            if isinstance(records, list) and records:
                return True
            if isinstance(records, Mapping) and records:
                return True
    return False


class UnderstatSource:
    """Fetch and parse exactly one canonical league-season scope at a time."""

    def __init__(self, client: UnderstatClient, *, today: Optional[date] = None):
        self.client = client
        self.today = today or datetime.now(timezone.utc).date()
        self.catalog = UnderstatCatalog(client, today=self.today)
        # #1431: fingerprints of the last parsed league response.
        self.last_league_hashes: dict[str, str] = {}
        self.cache = CacheState(getattr(client, "cache_dir", None))
        self.schema_warnings: list[dict[str, Any]] = []

    def confirm_cache(self) -> None:
        """Called by the runner after DQ, physical fence and terminal manifest."""
        self.cache.confirm()

    def _validate(self, validator: Any, payload: Any, response: str, **kwargs: Any) -> None:
        warnings: list[dict[str, Any]] = []
        try:
            validator(payload, warnings=warnings, **kwargs)
        finally:
            for warning in warnings:
                self.schema_warnings.append({**warning, "response": response})
                logger.warning("Understat unknown fields: response=%s path=%s fields=%s",
                               response, warning["path"], warning["fields"])

    @contextmanager
    def _keep_on_drift(self, payload: Any, cache_name: str) -> Iterator[None]:
        """Keep a response whose validation or parsing drifts, then re-raise.

        #1428 (R-02): one guard around everything that reads a league, match
        or team response (``validate_*`` and ``parse_*``); the exception and
        the runner's SCHEMA_DRIFT status stay unchanged.
        """

        try:
            yield
        except (UnderstatSchemaDrift, UnderstatPayloadError):
            save_schema_drift_payload(
                getattr(self.client, "cache_dir", None), cache_name, payload
            )
            raise

    def _scope(self, league: str, season_slug: str, source_season_id: int):
        definition = LEAGUE_BY_CANONICAL.get(league)
        if definition is None:
            raise ValueError(f"Unsupported Understat league: {league!r}")
        expected_slug = make_season_slug(source_season_id)
        if season_slug != expected_slug:
            raise ValueError(
                f"season/source mismatch: {season_slug!r} != {expected_slug!r} "
                f"for {source_season_id}"
            )
        return definition, UnderstatScope(
            league=league,
            source_league=definition.source_league,
            source_league_id=definition.source_league_id,
            season=season_slug,
            source_season_id=source_season_id,
            is_closed=source_season_id < current_source_season_id(self.today),
            discovered=True,
        )

    def league_snapshot(
        self,
        league: str,
        season_slug: str,
        source_season_id: int,
    ) -> dict[str, str]:
        """Fingerprint one fresh league response exactly as ``scrape_scope`` does.

        One ``getLeagueData`` request. A 404 returns ``{}`` (not published):
        for a closed scope that never matches a baseline, so the caller falls
        back to the full path, which fails as an unpublished closed scope.
        """

        self.schema_warnings = []
        definition, scope = self._scope(league, season_slug, source_season_id)
        try:
            league_payload = self.client.get_league_data(
                definition.source_league,
                source_season_id,
                force_refresh=True,
            )
        except UnderstatHTTPError as exc:
            if exc.status_code != 404:
                raise
            logger.warning(
                "Understat closed scope league response is not published: "
                "league=%s source_season_id=%s",
                league,
                source_season_id,
            )
            return {}
        if not isinstance(league_payload, Mapping):
            raise TypeError("getLeagueData payload must be an object")
        with self._keep_on_drift(
            league_payload,
            league_cache_name(definition.source_league, source_season_id),
        ):
            self._validate(
                validate_league_payload, league_payload,
                league_cache_name(definition.source_league, source_season_id),
            )
            return league_payload_hashes(
                {
                    "schedule": parse_schedule(league_payload, scope),
                    "players": parse_player_season_stats(league_payload, scope),
                    "team_match_stats": parse_team_match_stats(
                        league_payload, scope
                    ),
                }
            )

    def scrape_scope(
        self,
        league: str,
        season_slug: str,
        source_season_id: int,
        *,
        mode: str = "current",
        force_refresh: bool = False,
    ) -> dict[str, pd.DataFrame]:
        if mode not in {"current", "history", "reparse"}:
            raise ValueError("mode must be current, history, or reparse")
        # A previous failed/abandoned attempt must never certify a later one.
        self.cache = CacheState(getattr(self.client, "cache_dir", None))
        self.schema_warnings = []
        definition, scope = self._scope(league, season_slug, source_season_id)
        refresh_scope = force_refresh or mode in {"current", "reparse"}
        try:
            league_payload = self.client.get_league_data(
                definition.source_league,
                source_season_id,
                force_refresh=refresh_scope,
            )
        except UnderstatHTTPError as exc:
            if exc.status_code != 404:
                raise
            logger.info(
                "Understat scope is not published: league=%s source_season_id=%s",
                league,
                source_season_id,
            )
            league_payload = {"dates": [], "players": [], "teams": {}}
        if not isinstance(league_payload, Mapping):
            raise TypeError("getLeagueData payload must be an object")
        with self._keep_on_drift(
            league_payload,
            league_cache_name(definition.source_league, source_season_id),
        ):
            self._validate(
                validate_league_payload, league_payload,
                league_cache_name(definition.source_league, source_season_id),
            )
            schedule = parse_schedule(league_payload, scope)
            players = parse_player_season_stats(league_payload, scope)
            team_match = parse_team_match_stats(league_payload, scope)
            raw_matches: dict[int, Any] = {}
            for index, item in enumerate(league_payload["dates"]):
                parsed_id = _integer(item.get("id"), f"getLeagueData.dates[{index}].id")
                if parsed_id is None:
                    raise UnderstatSchemaDrift(
                        f"getLeagueData.dates[{index}].id: missing match id"
                    )
                raw_matches[parsed_id] = item
            result_mask = schedule["is_result"].fillna(False).astype(bool)
            records = schedule[result_mask].to_dict(orient="records")
            for row in records:
                for req_col in ("game_id", "home_team_id", "away_team_id"):
                    if row.get(req_col) is None or pd.isna(row.get(req_col)):
                        raise UnderstatSchemaDrift(
                            f"getLeagueData.dates: played match missing {req_col}"
                        )
                if row.get("date") is None or pd.isna(row.get("date")):
                    raise UnderstatSchemaDrift(
                        "getLeagueData.dates: played match missing datetime"
                    )
            active_teams: list[tuple[int, str, Mapping[str, Any]]] = []
            for team in _team_records(league_payload.get("teams")):
                if not team.get("history"):
                    continue
                tid = _integer(team.get("id"), "getLeagueData.teams[].id")
                if tid is None:
                    raise UnderstatSchemaDrift(
                        "getLeagueData.teams[].id: missing team id"
                    )
                active_teams.append((tid, str(team["title"]), team))
            active_teams.sort(key=lambda item: item[0])
        if not schedule.empty:
            self.catalog.record_league(definition, source_season_id, league_payload)
        # #1431: fingerprint before has_data is rewritten from match responses.
        self.last_league_hashes = league_payload_hashes(
            {"schedule": schedule, "players": players, "team_match_stats": team_match}
        )

        empty_shots, empty_player_match = parse_match_payload({}, scope, {})
        shots: list[pd.DataFrame] = []
        player_matches: list[pd.DataFrame] = []
        schedule.loc[result_mask, "has_data"] = False
        played_rows: list[dict[str, Any]] = []
        cache = self.cache
        incremental = mode == "current" and not force_refresh
        cached = {}
        fingerprints = {}
        mandatory = set()
        for row in records:
            game_id = int(row["game_id"])
            name = match_cache_name(game_id)
            fingerprints[game_id] = digest(raw_matches[game_id])
            cached[game_id] = cache.load(name, [league, source_season_id, game_id])
            entry = cached[game_id]
            if (entry is None or entry.get("fingerprint") != fingerprints[game_id]
                    or not _match_payload_is_complete(entry["payload"])
                    or row["date"].date() >= self.today - timedelta(days=2)):
                mandatory.add(game_id)
        rotation = cache.rotation(self.today, len(mandatory) + len(_team_records(league_payload.get("teams")))) if incremental else set()
        team_matches: dict[int, list[Any]] = {}
        for row in records:
            game_id = int(row["game_id"])
            name = match_cache_name(game_id)
            rotate = (incremental and game_id not in mandatory and name in rotation
                      and cache.claim_rotation(name, self.today))
            refresh = force_refresh or mode == "reparse" or (incremental and (game_id in mandatory or rotate))
            try:
                if incremental and not refresh:
                    match_payload = cached[game_id]["payload"]
                else:
                    cache.invalidate(name)
                    match_payload = self.client.get_match_data(game_id, force_refresh=refresh)
            except UnderstatHTTPError as exc:
                if exc.status_code == 404:
                    logger.warning("Understat match %s has no payload", row["game_id"])
                    continue
                raise
            if not match_payload:
                continue
            with self._keep_on_drift(
                match_payload,
                match_cache_name(int(row["game_id"])),
            ):
                self._validate(
                    validate_match_payload, match_payload,
                    match_cache_name(int(row["game_id"])),
                )
                shot_frame, player_frame = parse_match_payload(
                    match_payload, scope, row
                )
            schedule.loc[
                schedule["game_id"] == row["game_id"], "has_data"
            ] = _match_payload_has_rows(match_payload)
            if (refresh or not incremental) and _match_payload_is_complete(match_payload):
                cache.save(name, [league, source_season_id, game_id],
                           fingerprints[game_id], match_payload, self.today,
                           match_date=row["date"].date().isoformat(), staged=True)
            for team_id in (int(row["home_team_id"]), int(row["away_team_id"])):
                team_matches.setdefault(team_id, []).append(
                    [game_id, fingerprints[game_id], digest(match_payload)]
                )
            played_rows.append(row)
            shots.append(shot_frame)
            player_matches.append(player_frame)

        empty_player_team, empty_breakdowns = parse_team_payload(
            {}, scope, team_id=0, team_name=""
        )
        player_team_frames: list[pd.DataFrame] = []
        breakdown_frames: list[pd.DataFrame] = []
        # A schedule-only future scope deliberately makes no per-team calls.
        if played_rows:
            # #1428: a team without a played match (empty history) has no
            # team page yet; asking for it only returns empty statistics.
            for team_id, team_name, team_record in active_teams:
                name = team_cache_name(team_name, source_season_id)
                identity = [league, source_season_id, team_id]
                fingerprint = digest([team_record, sorted(team_matches.get(team_id, []))])
                entry = cache.load(name, identity) if incremental else None
                refresh = (refresh_scope if not incremental else
                           entry is None or entry.get("fingerprint") != fingerprint
                           or not _team_payload_is_complete(entry["payload"]))
                if refresh or not incremental:
                    cache.invalidate(name)
                team_payload = self.client.get_team_data(
                    team_name, source_season_id, force_refresh=refresh,
                ) if refresh or not incremental else entry["payload"]
                with self._keep_on_drift(
                    team_payload, team_cache_name(team_name, source_season_id)
                ):
                    self._validate(
                        validate_team_payload, team_payload,
                        team_cache_name(team_name, source_season_id),
                        source_season_id=source_season_id
                    )
                    player_team, breakdowns = parse_team_payload(
                        team_payload,
                        scope,
                        team_id=team_id,
                        team_name=team_name,
                    )
                if (refresh or not incremental) and _team_payload_is_complete(team_payload):
                    cache.save(name, identity, fingerprint, team_payload, self.today,
                               staged=True)
                player_team_frames.append(player_team)
                breakdown_frames.append(breakdowns)

        return {
            "understat_schedule": schedule,
            "understat_shots": _concat(shots, empty_shots),
            "understat_players": players,
            "understat_team_match_stats": team_match,
            "understat_player_match_stats": _concat(
                player_matches, empty_player_match
            ),
            "understat_player_team_season_stats": _concat(
                player_team_frames, empty_player_team
            ),
            "understat_team_season_breakdowns": _concat(
                breakdown_frames, empty_breakdowns
            ),
        }


def _team_records(value: Any) -> list[Mapping[str, Any]]:
    if isinstance(value, Mapping):
        values = value.values()
    elif isinstance(value, list):
        values = value
    else:
        values = ()
    return [item for item in values if isinstance(item, Mapping)]


__all__ = ["UnderstatSource"]
