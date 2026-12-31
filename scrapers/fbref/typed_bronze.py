"""Offline compatibility parsing and zero-Trino typed Bronze persistence.

This module is deliberately downstream of raw storage.  It accepts HTML bytes
or text supplied by a caller, delegates to the existing pure FBref parsers, and
never imports a URL builder, browser, HTTP client, or fetcher.

The legacy ``league`` and ``season`` columns are retained for current
Bronze/Silver consumers.  They are compatibility projections only:

* known competition IDs map to the aliases already used by the project;
* an unknown competition remains parseable and uses its source name (or a
  stable ``FBREF-<id>`` fallback);
* source-native competition and season IDs are always persisted separately.

The compatibility map must therefore never be iterated to choose crawl scope.
Discovery/frontier data is the sole authority for which pages reach this
adapter.
"""

from __future__ import annotations

import functools
import math
import re
import warnings
from dataclasses import dataclass
from datetime import date, datetime, timezone
from types import MappingProxyType
from typing import Any, Callable, Dict, Mapping, Optional, Sequence

import pandas as pd
import pyarrow as pa
from bs4 import BeautifulSoup

from scrapers.base.pyiceberg_writer import (
    DEFAULT_COMPARE_IGNORE_COLUMNS,
    PyIcebergBronzeWriter,
    WriteResult,
    WriteSpec,
    _canonical_arrow_rows,
    deduplicate_rows,
    rows_to_aligned_arrow,
    scope_filter_expression,
)
from scrapers.fbref.bronze import (
    arrow_type_to_trino_name,
    call_pyiceberg_io,
    columns_map_to_arrow_schema,
    dataframe_to_normalized_rows,
    ensure_and_evolve_pyiceberg_table,
    normalize_python_scalar,
    pyiceberg_table_exists,
    resolve_pyiceberg_writer,
    sanitize_arrow_type_for_fbref,
    scan_existing_tuples_for_in_filter,
)
from scrapers.fbref.constants import LEAGUE_IDS
from scrapers.fbref.discovery import has_valid_zero_table_season_signature
from scrapers.fbref.html_parser import (
    extract_tables_from_comments,
    find_player_stats_table,
    find_schedule_table,
    find_team_stats_table,
    team_stats_table_ids,
)
from scrapers.fbref.match_parser import (
    DatasetParseResult,
    DatasetStatus,
    MatchPageParseError,
    MatchParseResult,
    parse_match_html as parse_existing_match_html,
)
from scrapers.fbref.page_document import response_owns_target_page
from scrapers.fbref.parsers.table_parser import _comment_table_values
from scrapers.fbref.policy import (
    EMPTY_MATCH_DATA_REVIEW_INTERVAL,
    MATCH_DATASET_NAMES,
    RESTRICTED_DATA_REVIEW_INTERVAL,
    TYPED_BRONZE_PARSER_VERSION,
)
from scrapers.fbref.season_tables import standings_result
from scrapers.schemas.fbref import FBREF_SQUAD_ROSTER_SCHEMA, FBREF_STANDINGS_SCHEMA

# Output compatibility only.  This mapping is intentionally derived from the
# legacy aliases instead of being duplicated as another source of crawl scope.
COMPATIBILITY_LEAGUE_BY_COMPETITION_ID: Mapping[str, str] = MappingProxyType(
    {
        str(config["comp_id"]): alias
        for alias, config in LEAGUE_IDS.items()
    }
)

MATCH_DATASET_TABLES: Mapping[str, str] = MappingProxyType(
    {name: f"fbref_{name}" for name in MATCH_DATASET_NAMES}
)
MATCH_COMPLETION_DATASET = "match_player_stats"
MATCH_AVAILABILITY_TABLE = "fbref_dataset_availability"
SQUAD_ROSTER_TABLE = "fbref_squad_roster"

SEASON_DATASET_TABLES: Mapping[str, str] = MappingProxyType(
    {
        "standings": "fbref_standings",
        "player_stats": "fbref_player_stats",
        "team_stats": "fbref_team_stats",
        "player_shooting": "fbref_player_shooting",
        "team_shooting": "fbref_team_shooting",
        "player_passing": "fbref_player_passing",
        "team_passing": "fbref_team_passing",
        "player_passing_types": "fbref_player_passing_types",
        "team_passing_types": "fbref_team_passing_types",
        "player_gca": "fbref_player_gca",
        "team_gca": "fbref_team_gca",
        "player_defense": "fbref_player_defense",
        "team_defense": "fbref_team_defense",
        "player_possession": "fbref_player_possession",
        "team_possession": "fbref_team_possession",
        "player_playingtime": "fbref_player_playingtime",
        "team_playingtime": "fbref_team_playingtime",
        "player_misc": "fbref_player_misc",
        "team_misc": "fbref_team_misc",
        "keeper_keeper": "fbref_keeper_keeper",
        "keeper_keeper_adv": "fbref_keeper_keeper_adv",
    }
)

# Parser routing, not discovery scope.  A route is considered only when the
# caller supplies HTML for that already-discovered source page.
SEASON_ROUTE_DATASETS: Mapping[str, Sequence[tuple[str, str]]] = (
    MappingProxyType(
        {
            "standard": (("player", "stats"), ("team", "stats")),
            "shooting": (("player", "shooting"), ("team", "shooting")),
            "passing": (("player", "passing"), ("team", "passing")),
            "passing_types": (
                ("player", "passing_types"),
                ("team", "passing_types"),
            ),
            "gca": (("player", "gca"), ("team", "gca")),
            "defense": (("player", "defense"), ("team", "defense")),
            "possession": (
                ("player", "possession"),
                ("team", "possession"),
            ),
            "playingtime": (
                ("player", "playingtime"),
                ("team", "playingtime"),
            ),
            "misc": (("player", "misc"), ("team", "misc")),
            "keepers": (("keeper", "keeper"),),
            "keepersadv": (("keeper", "keeper_adv"),),
        }
    )
)

# Authoritative Bronze schemas for all FBref Silver (#2712) input tables and
# tests/fixtures/bronze_schemas.json. Pinning canonical types prevents sparse
# first-batch all-null numeric/timestamp columns from degrading to VARCHAR.
CANONICAL_TYPED_BRONZE_SCHEMAS: Mapping[str, Mapping[str, str]] = MappingProxyType(
    {
        "fbref_dataset_availability": {
            "match_id": "VARCHAR",
            "dataset": "VARCHAR",
            "availability": "VARCHAR",
            "reason": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_observed_at": "TIMESTAMP(6)",
            "review_after": "TIMESTAMP(6)",
        },
        "fbref_lineups": {
            "team": "VARCHAR",
            "player": "VARCHAR",
            "player_id": "VARCHAR",
            "is_starter": "BOOLEAN",
            "position": "VARCHAR",
            "number": "VARCHAR",
            "match_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
            "formation": "VARCHAR",
        },
        "fbref_match_events": {
            "minute": "VARCHAR",
            "event_type": "VARCHAR",
            "player": "VARCHAR",
            "player_id": "VARCHAR",
            "team": "VARCHAR",
            "team_side": "VARCHAR",
            "secondary_player": "VARCHAR",
            "secondary_player_id": "VARCHAR",
            "match_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_match_keeper_stats": {
            "player": "VARCHAR",
            "nation": "VARCHAR",
            "age": "VARCHAR",
            "min": "BIGINT",
            "shot stopping_sota": "BIGINT",
            "shot stopping_ga": "BIGINT",
            "shot stopping_saves": "BIGINT",
            "shot stopping_save%": "DOUBLE",
            "player_id": "VARCHAR",
            "team_side": "VARCHAR",
            "team": "VARCHAR",
            "match_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_match_managers": {
            "match_id": "VARCHAR",
            "side": "VARCHAR",
            "team": "VARCHAR",
            "manager_name": "VARCHAR",
            "manager_fbref_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_match_meta": {
            "venue": "VARCHAR",
            "attendance": "BIGINT",
            "home_team": "VARCHAR",
            "home_team_id": "VARCHAR",
            "home_goals": "BIGINT",
            "home_xg": "DOUBLE",
            "home_captain": "VARCHAR",
            "home_captain_id": "VARCHAR",
            "away_team": "VARCHAR",
            "away_team_id": "VARCHAR",
            "away_goals": "BIGINT",
            "away_xg": "DOUBLE",
            "away_captain": "VARCHAR",
            "away_captain_id": "VARCHAR",
            "match_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
        },
        "fbref_match_officials": {
            "referee": "VARCHAR",
            "ar1": "VARCHAR",
            "ar2": "VARCHAR",
            "fourth_official": "VARCHAR",
            "var": "VARCHAR",
            "match_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_match_player_stats": {
            "player": "VARCHAR",
            "#": "DOUBLE",
            "nation": "VARCHAR",
            "pos": "VARCHAR",
            "age": "VARCHAR",
            "min": "BIGINT",
            "gls": "BIGINT",
            "ast": "BIGINT",
            "pk": "BIGINT",
            "pkatt": "BIGINT",
            "sh": "BIGINT",
            "sot": "BIGINT",
            "crdy": "BIGINT",
            "crdr": "BIGINT",
            "fls": "BIGINT",
            "fld": "BIGINT",
            "off": "BIGINT",
            "crs": "BIGINT",
            "tklw": "BIGINT",
            "int": "BIGINT",
            "og": "BIGINT",
            "pkwon": "DOUBLE",
            "pkcon": "DOUBLE",
            "player_id": "VARCHAR",
            "team_side": "VARCHAR",
            "team": "VARCHAR",
            "match_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "parser_contract_version": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_match_team_stats": {
            "home_team": "VARCHAR",
            "away_team": "VARCHAR",
            "home_possession": "BIGINT",
            "away_possession": "BIGINT",
            "home_shots": "BIGINT",
            "away_shots": "BIGINT",
            "home_sot": "BIGINT",
            "away_sot": "BIGINT",
            "home_saves": "BIGINT",
            "away_saves": "BIGINT",
            "home_yellow_cards": "BIGINT",
            "home_red_cards": "BIGINT",
            "away_yellow_cards": "BIGINT",
            "away_red_cards": "BIGINT",
            "match_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_schedule": {
            "wk": "VARCHAR",
            "day": "VARCHAR",
            "date": "VARCHAR",
            "time": "VARCHAR",
            "home": "VARCHAR",
            "score": "VARCHAR",
            "away": "VARCHAR",
            "attendance": "VARCHAR",
            "venue": "VARCHAR",
            "referee": "VARCHAR",
            "match report": "VARCHAR",
            "notes": "VARCHAR",
            "match_url": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "round": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_squad_roster": {
            "source_target_id": "VARCHAR",
            "source_table_id": "VARCHAR",
            "source_table_caption": "VARCHAR",
            "source_row_index": "BIGINT",
            "_entity_type": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "squad_id": "VARCHAR",
            "player": "VARCHAR",
            "player_id": "VARCHAR",
            "nationality": "VARCHAR",
            "position": "VARCHAR",
            "age": "VARCHAR",
            "shirtnumber": "VARCHAR",
            "games": "BIGINT",
            "games_starts": "BIGINT",
            "minutes": "BIGINT",
            "_source": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
        },
        "fbref_standings": {
            "source_target_id": "VARCHAR",
            "source_table_id": "VARCHAR",
            "source_table_caption": "VARCHAR",
            "source_row_index": "BIGINT",
            "_entity_type": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "team": "VARCHAR",
            "team_id": "VARCHAR",
            "rank": "BIGINT",
            "games": "BIGINT",
            "wins": "BIGINT",
            "ties": "BIGINT",
            "losses": "BIGINT",
            "goals_for": "BIGINT",
            "goals_against": "BIGINT",
            "goal_diff": "BIGINT",
            "points": "BIGINT",
            "points_avg": "DOUBLE",
            "xg_for": "DOUBLE",
            "xg_against": "DOUBLE",
            "xg_diff": "DOUBLE",
            "notes": "VARCHAR",
            "_source": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
        },
        "fbref_keeper_keeper": {
            "rk": "VARCHAR",
            "player": "VARCHAR",
            "nation": "VARCHAR",
            "pos": "VARCHAR",
            "squad": "VARCHAR",
            "age": "VARCHAR",
            "born": "VARCHAR",
            "mp": "VARCHAR",
            "starts": "VARCHAR",
            "min": "VARCHAR",
            "90s": "VARCHAR",
            "ga": "VARCHAR",
            "ga90": "VARCHAR",
            "sota": "VARCHAR",
            "saves": "VARCHAR",
            "save%": "VARCHAR",
            "w": "VARCHAR",
            "d": "VARCHAR",
            "l": "VARCHAR",
            "cs": "VARCHAR",
            "cs%": "VARCHAR",
            "pkatt": "VARCHAR",
            "pka": "VARCHAR",
            "pksv": "VARCHAR",
            "pkm": "VARCHAR",
            "save%_1": "VARCHAR",
            "matches": "VARCHAR",
            "player_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "club": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_player_stats": {
            "rk": "VARCHAR",
            "player": "VARCHAR",
            "nation": "VARCHAR",
            "pos": "VARCHAR",
            "squad": "VARCHAR",
            "age": "VARCHAR",
            "born": "VARCHAR",
            "mp": "VARCHAR",
            "starts": "VARCHAR",
            "min": "VARCHAR",
            "90s": "VARCHAR",
            "gls": "VARCHAR",
            "ast": "VARCHAR",
            "g+a": "VARCHAR",
            "g-pk": "VARCHAR",
            "pk": "VARCHAR",
            "pkatt": "VARCHAR",
            "crdy": "VARCHAR",
            "crdr": "VARCHAR",
            "gls_1": "VARCHAR",
            "ast_1": "VARCHAR",
            "g+a_1": "VARCHAR",
            "g-pk_1": "VARCHAR",
            "g+a-pk": "VARCHAR",
            "matches": "VARCHAR",
            "player_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "club": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_player_shooting": {
            "rk": "VARCHAR",
            "player": "VARCHAR",
            "nation": "VARCHAR",
            "pos": "VARCHAR",
            "squad": "VARCHAR",
            "age": "VARCHAR",
            "born": "VARCHAR",
            "90s": "VARCHAR",
            "gls": "VARCHAR",
            "sh": "VARCHAR",
            "sot": "VARCHAR",
            "sot%": "VARCHAR",
            "sh/90": "VARCHAR",
            "sot/90": "VARCHAR",
            "g/sh": "VARCHAR",
            "g/sot": "VARCHAR",
            "pk": "VARCHAR",
            "pkatt": "VARCHAR",
            "matches": "VARCHAR",
            "player_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_player_misc": {
            "rk": "VARCHAR",
            "player": "VARCHAR",
            "nation": "VARCHAR",
            "pos": "VARCHAR",
            "squad": "VARCHAR",
            "age": "VARCHAR",
            "born": "VARCHAR",
            "90s": "VARCHAR",
            "crdy": "VARCHAR",
            "crdr": "VARCHAR",
            "2crdy": "VARCHAR",
            "fls": "VARCHAR",
            "fld": "VARCHAR",
            "off": "VARCHAR",
            "crs": "VARCHAR",
            "int": "VARCHAR",
            "tklw": "VARCHAR",
            "pkwon": "VARCHAR",
            "pkcon": "VARCHAR",
            "og": "VARCHAR",
            "matches": "VARCHAR",
            "player_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_player_playingtime": {
            "rk": "VARCHAR",
            "player": "VARCHAR",
            "nation": "VARCHAR",
            "pos": "VARCHAR",
            "squad": "VARCHAR",
            "age": "VARCHAR",
            "born": "VARCHAR",
            "mp": "VARCHAR",
            "min": "VARCHAR",
            "mn/mp": "VARCHAR",
            "min%": "VARCHAR",
            "90s": "VARCHAR",
            "starts": "VARCHAR",
            "mn/start": "VARCHAR",
            "compl": "VARCHAR",
            "subs": "VARCHAR",
            "mn/sub": "VARCHAR",
            "unsub": "VARCHAR",
            "ppm": "VARCHAR",
            "ong": "VARCHAR",
            "onga": "VARCHAR",
            "+/-": "VARCHAR",
            "+/-90": "VARCHAR",
            "on-off": "VARCHAR",
            "matches": "VARCHAR",
            "player_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_team_stats": {
            "squad": "VARCHAR",
            "# pl": "BIGINT",
            "age": "DOUBLE",
            "poss": "DOUBLE",
            "mp": "BIGINT",
            "starts": "BIGINT",
            "min": "BIGINT",
            "90s": "DOUBLE",
            "gls": "BIGINT",
            "ast": "BIGINT",
            "g+a": "BIGINT",
            "g-pk": "BIGINT",
            "pk": "BIGINT",
            "pkatt": "BIGINT",
            "crdy": "BIGINT",
            "crdr": "BIGINT",
            "gls_1": "DOUBLE",
            "ast_1": "DOUBLE",
            "g+a_1": "DOUBLE",
            "g-pk_1": "DOUBLE",
            "g+a-pk": "DOUBLE",
            "team_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_team_shooting": {
            "squad": "VARCHAR",
            "# pl": "BIGINT",
            "90s": "DOUBLE",
            "gls": "BIGINT",
            "sh": "BIGINT",
            "sot": "BIGINT",
            "sot%": "DOUBLE",
            "sh/90": "DOUBLE",
            "sot/90": "DOUBLE",
            "g/sh": "DOUBLE",
            "g/sot": "DOUBLE",
            "pk": "BIGINT",
            "pkatt": "BIGINT",
            "team_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_team_misc": {
            "squad": "VARCHAR",
            "# pl": "BIGINT",
            "90s": "DOUBLE",
            "crdy": "BIGINT",
            "crdr": "BIGINT",
            "2crdy": "BIGINT",
            "fls": "BIGINT",
            "fld": "BIGINT",
            "off": "BIGINT",
            "crs": "BIGINT",
            "int": "BIGINT",
            "tklw": "BIGINT",
            "pkwon": "DOUBLE",
            "pkcon": "DOUBLE",
            "og": "BIGINT",
            "team_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
        "fbref_team_playingtime": {
            "squad": "VARCHAR",
            "# pl": "BIGINT",
            "age": "DOUBLE",
            "mp": "BIGINT",
            "min": "BIGINT",
            "mn/mp": "BIGINT",
            "min%": "BIGINT",
            "90s": "DOUBLE",
            "starts": "BIGINT",
            "mn/start": "BIGINT",
            "compl": "BIGINT",
            "subs": "BIGINT",
            "mn/sub": "BIGINT",
            "unsub": "BIGINT",
            "ppm": "DOUBLE",
            "ong": "BIGINT",
            "onga": "BIGINT",
            "+/-": "BIGINT",
            "+/-90": "DOUBLE",
            "team_id": "VARCHAR",
            "league": "VARCHAR",
            "season": "BIGINT",
            "stat_type": "VARCHAR",
            "_source": "VARCHAR",
            "_entity_type": "VARCHAR",
            "_ingested_at": "TIMESTAMP(6)",
            "_batch_id": "VARCHAR",
            "source_competition_id": "VARCHAR",
            "source_season_id": "VARCHAR",
        },
    }
)

_SPLIT_YEAR_RE = re.compile(r"^(?P<start>\d{4})[-–](?P<end>\d{4})$")
_SINGLE_YEAR_RE = re.compile(r"^\d{4}$")


def _legacy_season_year(*candidates: Optional[str]) -> Optional[int]:
    """Extract a 4-digit start year only when the source supplied a valid year."""

    for candidate in candidates:
        value = str(candidate or "").strip()
        if _SINGLE_YEAR_RE.fullmatch(value):
            return int(value)
        match = _SPLIT_YEAR_RE.fullmatch(value)
        if match:
            return int(match.group("start"))
    return None


class TypedBronzeError(RuntimeError):
    """Typed compatibility parsing or persistence failed."""


class TypedBronzePersistenceError(TypedBronzeError):
    """A typed dataset could not be committed safely."""


class TypedBronzeBatchUnsupported(TypedBronzePersistenceError):
    """The cohort must use the already-claimed sequential fallback."""


_CLEAR_TO_EMPTY_STATUSES = frozenset(
    {
        DatasetStatus.EMPTY.value,
        DatasetStatus.RESTRICTED.value,
        DatasetStatus.NOT_APPLICABLE.value,
    }
)
_DISABLED_REASONS = frozenset(
    {
        "dataset_not_requested",
        "dataset_disabled",
        "source_container_not_published",
        "typed_source_table_not_published",
    }
)
_NOT_REQUESTED_REASONS = frozenset(
    {"dataset_not_requested", "dataset_disabled"}
)


def typed_result_requires_persistence(result: DatasetParseResult) -> bool:
    """Whether a parsed result must replace live typed state.

    Explicit empty-like observations are writes too: they replace the exact
    source partition or match with zero rows. A dataset omitted by caller
    configuration remains untouched.
    """

    status = str(getattr(result.status, "value", result.status)).casefold()
    if status == DatasetStatus.AVAILABLE.value:
        return True
    return (
        status in _CLEAR_TO_EMPTY_STATUSES
        and str(result.reason or "").casefold() not in _DISABLED_REASONS
    )


def _persistence_action(result: DatasetParseResult) -> str:
    status = str(getattr(result.status, "value", result.status)).casefold()
    if status == DatasetStatus.ERROR.value:
        raise TypedBronzePersistenceError(
            f"Cannot persist parser error for {result.dataset}"
        )
    if not typed_result_requires_persistence(result):
        if (
            status in _CLEAR_TO_EMPTY_STATUSES
            and str(result.reason or "").casefold() in _DISABLED_REASONS
        ):
            return "skip"
        raise TypedBronzePersistenceError(
            f"Unknown typed status for {result.dataset}: {status!r}"
        )
    if status == DatasetStatus.AVAILABLE.value:
        if result.frame is None or result.frame.empty:
            raise TypedBronzePersistenceError(
                f"Available dataset {result.dataset} has no rows"
            )
        return "write"
    return "clear"


@dataclass(frozen=True)
class TypedSourceContext:
    """Source-native identity plus a non-authoritative legacy projection."""

    source_competition_id: str
    source_season_id: str
    competition_name: Optional[str] = None
    season_label: Optional[str] = None
    compatibility_season: Optional[int] = None

    def __post_init__(self) -> None:
        if not str(self.source_competition_id).strip():
            raise ValueError("source_competition_id must not be blank")
        if not str(self.source_season_id).strip():
            raise ValueError("source_season_id must not be blank")
        if self.compatibility_season is not None:
            value = int(self.compatibility_season)
            if value < 1000 or value > 9999:
                raise ValueError("compatibility_season must be a four-digit year")

    @property
    def league(self) -> str:
        competition_id = str(self.source_competition_id)
        known = COMPATIBILITY_LEAGUE_BY_COMPETITION_ID.get(competition_id)
        if known:
            return known
        if self.competition_name and self.competition_name.strip():
            return self.competition_name.strip()
        return f"FBREF-{competition_id}"

    @property
    def season(self) -> Optional[int]:
        """Return a legacy year only when the source supplied one.

        No second year or URL is synthesized.  Opaque source season IDs remain
        ``None`` unless the registry supplies an explicit compatibility year.
        """

        if self.compatibility_season is not None:
            return int(self.compatibility_season)
        return _legacy_season_year(self.season_label, self.source_season_id)


@dataclass(frozen=True)
class TypedMatchPersistItem:
    """One already-parsed match observation ready for typed persistence."""

    parsed: MatchParseResult
    match_id: str
    context: TypedSourceContext
    run_id: str
    target_identity: str


@dataclass(frozen=True)
class TypedSquadRosterPersistItem:
    """One already-parsed squad roster observation ready for typed persistence."""

    result: DatasetParseResult
    source_target_id: str
    season_id: Optional[str]
    run_id: str
    context: Optional[TypedSourceContext] = None


@dataclass(frozen=True)
class TypedSourcePartitionPersistItem:
    """One already-parsed schedule or season-stats dataset ready for batch persistence."""

    dataset: str
    table: str
    result: DatasetParseResult
    context: TypedSourceContext
    run_id: str
    source_target_id: Optional[str] = None


@dataclass(frozen=True)
class _ValidatedMatchPersistItem:
    item: TypedMatchPersistItem
    actions: Mapping[str, str]
    availability_rows: tuple[dict[str, object], ...]


@dataclass(frozen=True)
class _PreparedTypedTableWrite:
    dataset: str
    table: str
    decorated: Optional[pd.DataFrame]
    affected_match_ids: tuple[str, ...]
    batch_id: str


@dataclass(frozen=True)
class _PreparedMatchBatch:
    table_writes: tuple[_PreparedTypedTableWrite, ...]
    availability: pd.DataFrame
    batch_match_ids: tuple[str, ...]
    batch_id: str
    counts: tuple[Dict[str, int], ...]


def compatibility_league_alias(
    source_competition_id: str,
    *,
    competition_name: Optional[str] = None,
) -> str:
    """Project a discovered competition into the legacy ``league`` column."""

    return TypedSourceContext(
        source_competition_id=str(source_competition_id),
        source_season_id="compatibility-only",
        competition_name=competition_name,
    ).league


def _html_text(html: str | bytes) -> str:
    if isinstance(html, bytes):
        return html.decode("utf-8", errors="replace")
    if not isinstance(html, str):
        raise TypeError("stored HTML must be str or bytes")
    return html


def _apply_source_context(
    frame: pd.DataFrame, context: TypedSourceContext
) -> pd.DataFrame:
    # Parser frames are newly allocated and have no external owner. Enriching
    # them in place avoids copying every match dataset during offline replay.
    output = frame
    output["league"] = context.league
    # Preserve the existing BIGINT Bronze contract even when an opaque source
    # season has no honest legacy projection.  A plain all-None object column
    # would otherwise create VARCHAR on a fresh table.
    output["season"] = pd.Series(
        [context.season] * len(output),
        index=output.index,
        dtype="Int64",
    )
    output["source_competition_id"] = str(context.source_competition_id)
    output["source_season_id"] = str(context.source_season_id)
    return output


def _table_has_materialized_rows(table) -> bool:
    body = table.find("tbody")
    rows = (body or table).find_all("tr")
    return any(
        "thead" not in set(row.get("class") or [])
        and bool(row.get_text(" ", strip=True))
        for row in rows
    )


def _matching_tables(soup, comment_tables, predicate):
    tables = list(soup.find_all("table")) + _comment_table_values(comment_tables)
    return [
        table
        for table in tables
        if predicate(str(table.get("id") or "").casefold())
    ]


def _season_source_tables(
    soup,
    comment_tables,
    *,
    category: str,
    stat_type: str,
):
    source_type = "playing_time" if stat_type == "playingtime" else stat_type
    if category == "team":
        exact = set(team_stats_table_ids(stat_type))
        return _matching_tables(
            soup,
            comment_tables,
            lambda table_id: table_id in exact,
        )
    exact = {
        f"stats_{source_type}",
        f"stats_{stat_type}",
        f"stats_{source_type}_all",
        f"stats_{stat_type}_all",
    }
    if stat_type in {"stats", "standard"}:
        exact.add("stats_standard")
    return _matching_tables(
        soup,
        comment_tables,
        lambda table_id: table_id in exact,
    )


def parse_schedule_html(
    html: str | bytes,
    *,
    context: TypedSourceContext,
) -> DatasetParseResult:
    """Parse one stored schedule page without constructing or fetching a URL."""

    soup = BeautifulSoup(_html_text(html), "html.parser")
    try:
        comment_tables = extract_tables_from_comments(soup)
        frame = find_schedule_table(
            soup,
            comment_tables,
            str(context.source_season_id),
            str(context.source_competition_id),
        )
        if frame is None or frame.empty:
            schedule_tables = _matching_tables(
                soup,
                comment_tables,
                lambda table_id: "sched" in table_id,
            )
            has_schedule_table = bool(schedule_tables)
            has_schedule_rows = any(
                _table_has_materialized_rows(table)
                for table in schedule_tables
            )
            safe_empty = has_schedule_table and not has_schedule_rows
            return DatasetParseResult(
                dataset="schedule",
                status=(
                    DatasetStatus.EMPTY
                    if safe_empty
                    else DatasetStatus.ERROR
                ),
                reason=(
                    "schedule_table_empty"
                    if safe_empty
                    else (
                        "schedule_table_unparsed"
                        if has_schedule_table
                        else "schedule_table_missing"
                    )
                ),
                error_type=(
                    None
                    if safe_empty
                    else (
                        "SchedulePageSchemaDriftError"
                        if has_schedule_table
                        else "SchedulePageContractError"
                    )
                ),
                error_message=(
                    None
                    if safe_empty
                    else (
                        "Schedule table has rows but could not be parsed"
                        if has_schedule_table
                        else "No schedule table in stored HTML"
                    )
                ),
            )
        return DatasetParseResult(
            dataset="schedule",
            status=DatasetStatus.AVAILABLE,
            frame=_apply_source_context(frame, context),
        )
    except Exception as exc:
        return DatasetParseResult(
            dataset="schedule",
            status=DatasetStatus.ERROR,
            reason="parser_exception",
            error_type=type(exc).__name__,
            error_message=str(exc)[:1000],
            exception=exc,
        )
    finally:
        soup.decompose()


def parse_match_html(
    html: str | bytes,
    *,
    match_id: str,
    context: TypedSourceContext,
    enabled_datasets: Optional[set[str]] = None,
    require_player_contract: bool = True,
    source_unavailable_datasets: Optional[set[str]] = None,
) -> MatchParseResult:
    """Parse a stored match page and attach both source-native identifiers."""

    if not str(match_id).strip():
        raise ValueError("match_id must not be blank")
    result = parse_existing_match_html(
        _html_text(html),
        match_id=str(match_id),
        league=context.league,
        season=context.season,
        enabled_datasets=enabled_datasets,
        require_player_contract=require_player_contract,
        source_unavailable_datasets=source_unavailable_datasets,
    )
    for dataset in result.datasets.values():
        if dataset.frame is not None and not dataset.frame.empty:
            dataset.frame = _apply_source_context(dataset.frame, context)
    return result


def _season_dataset_name(category: str, stat_type: str) -> str:
    if category == "keeper":
        return f"keeper_{stat_type}"
    return f"{category}_{stat_type}"


def parse_season_stats_html(
    html: str | bytes,
    *,
    context: TypedSourceContext,
    stat_route: str,
    canonical_url: Optional[str] = None,
    include_standings: bool = False,
) -> Dict[str, DatasetParseResult]:
    """Parse stable typed datasets from one already-discovered season page."""

    normalized_route = str(stat_route).strip().casefold()
    if normalized_route == "stats":
        normalized_route = "standard"
    extracts = SEASON_ROUTE_DATASETS.get(normalized_route)
    if extracts is None:
        raise ValueError(f"Unsupported typed season stat route: {stat_route!r}")

    html_text = _html_text(html)
    soup = BeautifulSoup(html_text, "html.parser")
    results: Dict[str, DatasetParseResult] = {}
    try:
        comment_tables = extract_tables_from_comments(soup)
        if include_standings:
            results["standings"] = standings_result(
                [*soup.find_all("table"), *_comment_table_values(comment_tables)],
                soup=soup,
                canonical_url=canonical_url,
                competition_id=context.source_competition_id,
                season_id=context.source_season_id,
            )
        has_any_table = soup.find("table") is not None or bool(comment_tables)
        valid_zero_table_page = not has_any_table and (
            has_valid_zero_table_season_signature(
                html_text,
                competition_id=context.source_competition_id,
                season_id=context.source_season_id,
                season_label=context.season_label,
            )
            or (
                bool(canonical_url)
                and response_owns_target_page(
                    html_text, canonical_url=str(canonical_url)
                )
            )
        )
        for category, stat_type in extracts:
            dataset_name = _season_dataset_name(category, stat_type)
            try:
                if category == "team":
                    frame = find_team_stats_table(
                        soup, comment_tables, stat_type
                    )
                else:
                    frame = find_player_stats_table(
                        soup, comment_tables, stat_type
                    )
                if frame is None or frame.empty:
                    source_tables = _season_source_tables(
                        soup,
                        comment_tables,
                        category=category,
                        stat_type=stat_type,
                    )
                    has_rows = any(
                        _table_has_materialized_rows(table)
                        for table in source_tables
                    )
                    if not has_any_table and not valid_zero_table_page:
                        results[dataset_name] = DatasetParseResult(
                            dataset=dataset_name,
                            status=DatasetStatus.ERROR,
                            reason="zero_table_season_identity_missing",
                            error_type="SeasonPageContractError",
                            error_message=(
                                "Table-free season response lacks the expected "
                                "source identity and competition history backlink"
                            ),
                        )
                    elif source_tables and not has_rows:
                        results[dataset_name] = DatasetParseResult(
                            dataset=dataset_name,
                            status=DatasetStatus.EMPTY,
                            reason="typed_source_table_empty",
                        )
                    else:
                        results[dataset_name] = DatasetParseResult(
                            dataset=dataset_name,
                            status=(
                                DatasetStatus.ERROR
                                if source_tables
                                else DatasetStatus.NOT_APPLICABLE
                            ),
                            reason=(
                                "typed_source_table_unparsed"
                                if source_tables
                                else "typed_source_table_not_published"
                            ),
                            error_type=(
                                "SeasonPageSchemaDriftError"
                                if source_tables
                                else None
                            ),
                            error_message=(
                                f"Source table for {dataset_name} has rows "
                                "but parser returned none"
                                if source_tables
                                else None
                            ),
                        )
                    continue
                if category in {"player", "keeper"} and "Player" in frame:
                    frame = frame.copy()
                    frame["Player"] = frame["Player"].astype(str).str.replace(
                        r"^\d+\s*", "", regex=True
                    )
                frame["stat_type"] = stat_type
                results[dataset_name] = DatasetParseResult(
                    dataset=dataset_name,
                    status=DatasetStatus.AVAILABLE,
                    frame=_apply_source_context(frame, context),
                )
            except Exception as exc:
                results[dataset_name] = DatasetParseResult(
                    dataset=dataset_name,
                    status=DatasetStatus.ERROR,
                    reason="parser_exception",
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    exception=exc,
                )
        return results
    finally:
        soup.decompose()


def _integer_bounds(pa_type: pa.DataType) -> tuple[int, int]:
    bit_width = int(getattr(pa_type, "bit_width", 64))
    if pa.types.is_unsigned_integer(pa_type):
        return (0, (1 << bit_width) - 1)
    half = 1 << (bit_width - 1)
    return (-half, half - 1)


def _validate_scalar_for_field(value: Any, field: pa.Field) -> None:
    """Secret-safe preflight checking value coercibility without echoing raw strings."""

    if value is None:
        return
    target_type = field.type
    trino_name = arrow_type_to_trino_name(target_type)
    if pa.types.is_integer(target_type):
        if isinstance(value, bool):
            raise ValueError(
                f"Column {field.name!r} ({trino_name}) rejects boolean value"
            )
        parsed_int: Optional[int] = None
        if isinstance(value, int):
            parsed_int = value
        elif isinstance(value, float):
            if not (math.isfinite(value) and value.is_integer()):
                raise ValueError(
                    f"Column {field.name!r} ({trino_name}) rejects non-integral float"
                )
            parsed_int = int(value)
        elif isinstance(value, str):
            text = value.strip()
            if text and text.isascii():
                digits = text[1:] if text[0] in "+-" else text
                if digits and digits.isdigit():
                    parsed_int = int(text, 10)
        if parsed_int is None:
            raise ValueError(
                f"Column {field.name!r} ({trino_name}) cannot coerce {type(value).__name__}"
            )
        low, high = _integer_bounds(target_type)
        if not (low <= parsed_int <= high):
            raise ValueError(
                f"Column {field.name!r} ({trino_name}) integer value out of range"
            )
        return
    if pa.types.is_floating(target_type):
        if isinstance(value, bool):
            raise ValueError(
                f"Column {field.name!r} ({trino_name}) rejects boolean value"
            )
        try:
            num = float(value)
        except (TypeError, ValueError):
            raise ValueError(
                f"Column {field.name!r} ({trino_name}) cannot coerce {type(value).__name__}"
            ) from None
        if not math.isfinite(num):
            raise ValueError(
                f"Column {field.name!r} ({trino_name}) rejects non-finite float"
            )
        return
    if pa.types.is_boolean(target_type):
        if not isinstance(value, bool):
            raise ValueError(
                f"Column {field.name!r} ({trino_name}) expects bool, got {type(value).__name__}"
            )
        return
    if pa.types.is_timestamp(target_type):
        if isinstance(value, datetime):
            return
        if isinstance(value, str):
            text = value.strip()
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            try:
                datetime.fromisoformat(text)
                return
            except ValueError:
                pass
        raise ValueError(
            f"Column {field.name!r} ({trino_name}) expects timestamp, got {type(value).__name__}"
        )
    if pa.types.is_date(target_type):
        if isinstance(value, (date, datetime)):
            return
        if isinstance(value, str):
            try:
                date.fromisoformat(value.strip()[:10])
                return
            except ValueError:
                pass
        raise ValueError(
            f"Column {field.name!r} ({trino_name}) expects date, got {type(value).__name__}"
        )


def _validate_rows_against_arrow_schema(
    rows: Sequence[Mapping[str, Any]],
    target_schema: pa.Schema,
) -> None:
    if not rows:
        return
    for field in target_schema:
        for row in rows:
            _validate_scalar_for_field(row.get(field.name), field)


class FBrefTypedBronzeWriter:
    """Write typed Bronze tables directly via PyIcebergBronzeWriter (zero Trino)."""

    def __init__(
        self,
        manager: Optional[Any] = None,
        *,
        schema: str = "bronze",
        pyiceberg_writer: Optional[PyIcebergBronzeWriter] = None,
        catalog_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        self.pyiceberg_writer = resolve_pyiceberg_writer(
            manager,
            pyiceberg_writer=pyiceberg_writer,
            catalog_factory=catalog_factory,
        )
        self.manager = None
        self.schema = schema
        # Cache only affirmative target metadata: another observation may
        # introduce an additive parser column, while a transient failed
        # existence probe must never become a cached "table is absent" decision.
        self._known_tables: set[str] = set()
        self._absent_tables: set[str] = set()
        self._table_columns: Dict[str, Dict[str, str]] = {}
        self._table_schemas: Dict[str, pa.Schema] = {}

    @staticmethod
    def _normalized_columns(
        columns: Mapping[str, str],
    ) -> Dict[str, str]:
        return {
            str(name).casefold(): str(column_type)
            for name, column_type in columns.items()
        }

    @staticmethod
    def _schema_to_columns_map(arrow_schema: pa.Schema) -> Dict[str, str]:
        return {
            field.name.casefold(): arrow_type_to_trino_name(field.type)
            for field in arrow_schema
        }

    @staticmethod
    def _require_textual_scope_columns(
        table: str,
        columns: Mapping[str, str],
        required: Sequence[str],
    ) -> None:
        normalized = FBrefTypedBronzeWriter._normalized_columns(columns)
        invalid = [
            column
            for column in required
            if column.casefold() not in normalized
            or not normalized[column.casefold()].strip().upper().startswith(
                ("VARCHAR", "CHAR")
            )
        ]
        if invalid:
            names = ", ".join(invalid)
            raise TypedBronzePersistenceError(
                f"{table} requires textual {names} for its delete scope"
            )

    @staticmethod
    def _build_desired_arrow_schema(
        table: str,
        frame: pd.DataFrame,
        *,
        schema: Optional[pa.Schema] = None,
    ) -> pa.Schema:
        inferred = pa.Table.from_pandas(
            frame, schema=schema, preserve_index=False
        ).schema
        canonical_cols = CANONICAL_TYPED_BRONZE_SCHEMAS.get(table)
        fields: list[pa.Field] = []
        seen: set[str] = set()
        if canonical_cols is not None:
            canonical_schema = columns_map_to_arrow_schema(canonical_cols)
            for field in canonical_schema:
                fields.append(pa.field(field.name, field.type, nullable=True))
                seen.add(field.name.casefold())
        if schema is not None:
            for field in schema:
                if field.name.casefold() not in seen:
                    fields.append(
                        pa.field(
                            field.name,
                            sanitize_arrow_type_for_fbref(field.type),
                            nullable=True,
                        )
                    )
                    seen.add(field.name.casefold())
        for field in inferred:
            if field.name.casefold() not in seen:
                fields.append(
                    pa.field(
                        field.name,
                        sanitize_arrow_type_for_fbref(field.type),
                        nullable=True,
                    )
                )
                seen.add(field.name.casefold())
        return pa.schema(fields)

    def _cached_table_schema(self, table: str) -> pa.Schema:
        cached = self._table_schemas.get(table)
        if cached is not None:
            return cached
        exists, arrow_schema = pyiceberg_table_exists(
            self.pyiceberg_writer, self.schema, table
        )
        if not exists or arrow_schema is None:
            raise TypedBronzePersistenceError(
                f"Expected Iceberg table {self.schema}.{table} is missing"
            )
        self._table_schemas[table] = arrow_schema
        self._table_columns[table] = self._schema_to_columns_map(arrow_schema)
        self._known_tables.add(table)
        self._absent_tables.discard(table)
        return arrow_schema

    def _cached_table_columns(self, table: str) -> Dict[str, str]:
        cached = self._table_columns.get(table)
        if cached is not None:
            return dict(cached)
        self._cached_table_schema(table)
        return dict(self._table_columns[table])

    def _partition_scope_for_context(
        self, table: str, context: TypedSourceContext
    ) -> Dict[str, Any]:
        cols = self._cached_table_columns(table)
        scope: Dict[str, Any] = {}
        if (
            cols.get("league", "").strip().upper().startswith(("VARCHAR", "CHAR"))
            and context.league
        ):
            scope["league"] = str(context.league)
        if (
            cols.get("season", "").strip().upper()
            in {"BIGINT", "INTEGER", "INT", "SMALLINT", "TINYINT"}
            and context.season is not None
        ):
            scope["season"] = int(context.season)
        return scope

    def _table_snapshot_partition_scope(
        self,
        table: str,
        *,
        season_id: Optional[str],
        context: Optional[TypedSourceContext],
    ) -> Dict[str, Any]:
        if context is not None:
            return self._partition_scope_for_context(table, context)
        year = _legacy_season_year(season_id)
        cols = self._cached_table_columns(table)
        if (
            year is not None
            and cols.get("season", "").strip().upper()
            in {"BIGINT", "INTEGER", "INT", "SMALLINT", "TINYINT"}
        ):
            return {"season": int(year)}
        return {}

    def _ensure_table(
        self,
        table: str,
        frame: pd.DataFrame,
        *,
        schema: Optional[pa.Schema] = None,
    ) -> Dict[str, str]:
        desired = self._build_desired_arrow_schema(
            table, frame, schema=schema
        )
        partitions = tuple(
            col for col in ("league", "season") if col in desired.names
        )
        cached_schema = self._table_schemas.get(table)
        if cached_schema is not None:
            existing_names = {f.name.casefold() for f in cached_schema}
            if all(f.name.casefold() in existing_names for f in desired):
                return dict(self._table_columns[table])

        resolved_schema = ensure_and_evolve_pyiceberg_table(
            self.pyiceberg_writer,
            self.schema,
            table,
            desired,
            partition_columns=partitions,
            known_existing=(cached_schema is not None),
        )
        self._table_schemas[table] = resolved_schema
        self._table_columns[table] = self._schema_to_columns_map(
            resolved_schema
        )
        self._known_tables.add(table)
        self._absent_tables.discard(table)
        return dict(self._table_columns[table])

    @staticmethod
    def _decorate(
        frame: pd.DataFrame,
        *,
        dataset: str,
        context: Optional[TypedSourceContext],
        run_id: str,
        ingested_at: datetime,
    ) -> pd.DataFrame:
        output = frame if context is None else _apply_source_context(frame, context)
        output["_source"] = "fbref"
        output["_entity_type"] = dataset
        output["_ingested_at"] = ingested_at
        output["_batch_id"] = str(run_id)
        return output

    def _purge_legacy_null_source_rows_if_present(
        self,
        *,
        table: str,
        context: TypedSourceContext,
        run_id: str,
        target_schema: pa.Schema,
    ) -> None:
        """Remove pre-source-ID legacy rows in `(league, season)` without touching neighbors."""

        if context.season is None:
            return
        schema_names = {f.name for f in target_schema}
        if not {"league", "season", "source_competition_id", "source_season_id"}.issubset(
            schema_names
        ):
            return
        partition_scope = {
            "league": context.league,
            "season": int(context.season),
        }
        projected = call_pyiceberg_io(
            f"scan_keys legacy {self.schema}.{table}",
            lambda: self.pyiceberg_writer.scan_keys(
                self.schema,
                table,
                ("source_competition_id", "source_season_id"),
                scope_filter=partition_scope,
            ),
        )
        if projected.num_rows == 0:
            return
        comp_vals = projected["source_competition_id"].to_pylist()
        season_vals = projected["source_season_id"].to_pylist()
        has_legacy_nulls = any(
            comp_vals[idx] is None and season_vals[idx] is None
            for idx in range(projected.num_rows)
        )
        if not has_legacy_nulls:
            return
        existing_arrow = call_pyiceberg_io(
            f"scan_table legacy {self.schema}.{table}",
            lambda: self.pyiceberg_writer.scan_table(
                self.schema,
                table,
                row_filter=partition_scope,
            ),
        )
        kept = [
            row
            for row in existing_arrow.to_pylist()
            if not (
                row.get("source_competition_id") is None
                and row.get("source_season_id") is None
            )
        ]
        spec = WriteSpec(
            database=self.schema,
            table=table,
            mode="replace_scope",
            natural_key=(),
            scope_filter=partition_scope,
            source="fbref",
            batch_id=run_id,
            min_replace_ratio=1e-9,
            allow_empty_replace=True,
        )
        call_pyiceberg_io(
            f"replace_scope legacy {self.schema}.{table}",
            lambda: self.pyiceberg_writer.commit_batch(kept, spec),
        )

    def _persist_source_partition_frame(
        self,
        *,
        dataset: str,
        table: str,
        frame: pd.DataFrame,
        context: TypedSourceContext,
        run_id: str,
        ingested_at: datetime,
    ) -> int:
        decorated = self._decorate(
            frame,
            dataset=dataset,
            context=context,
            run_id=run_id,
            ingested_at=ingested_at,
        )
        target_types = self._ensure_table(table, decorated)
        self._require_textual_scope_columns(
            table,
            target_types,
            ("source_competition_id", "source_season_id"),
        )
        target_schema = self._cached_table_schema(table)
        rows = dataframe_to_normalized_rows(decorated, target_schema)
        _validate_rows_against_arrow_schema(rows, target_schema)
        self._purge_legacy_null_source_rows_if_present(
            table=table,
            context=context,
            run_id=run_id,
            target_schema=target_schema,
        )
        scope = {
            **self._partition_scope_for_context(table, context),
            "source_competition_id": str(context.source_competition_id),
            "source_season_id": str(context.source_season_id),
        }
        spec = WriteSpec(
            database=self.schema,
            table=table,
            mode="replace_scope",
            natural_key=(),
            scope_filter=scope,
            source="fbref",
            batch_id=run_id,
            min_replace_ratio=1e-9,
            allow_empty_replace=True,
        )
        result: WriteResult = call_pyiceberg_io(
            f"replace_scope {self.schema}.{table}",
            lambda: self.pyiceberg_writer.commit_batch(rows, spec),
        )
        if not result.skipped_idempotent and result.rows_written != len(rows):
            raise TypedBronzePersistenceError(
                f"Row count mismatch for {table}: "
                f"written={result.rows_written}, expected={len(rows)}"
            )
        return len(rows)

    def _persist_source_partition_empty(
        self,
        *,
        table: str,
        context: TypedSourceContext,
        run_id: str,
    ) -> int:
        if table in self._absent_tables:
            return 0
        if table not in self._known_tables:
            exists, arrow_schema = pyiceberg_table_exists(
                self.pyiceberg_writer, self.schema, table
            )
            if not exists or arrow_schema is None:
                self._absent_tables.add(table)
                return 0
            self._table_schemas[table] = arrow_schema
            self._table_columns[table] = self._schema_to_columns_map(
                arrow_schema
            )
            self._known_tables.add(table)
            self._absent_tables.discard(table)

        existing = self._cached_table_columns(table)
        missing_source_cols = [
            col
            for col in ("source_competition_id", "source_season_id")
            if col.casefold() not in existing
        ]
        if missing_source_cols:
            current_schema = self._cached_table_schema(table)
            evolved_desired = pa.schema(
                [
                    *current_schema,
                    *(
                        pa.field(col, pa.string(), nullable=True)
                        for col in missing_source_cols
                    ),
                ]
            )
            resolved = ensure_and_evolve_pyiceberg_table(
                self.pyiceberg_writer,
                self.schema,
                table,
                evolved_desired,
                known_existing=True,
            )
            self._table_schemas[table] = resolved
            self._table_columns[table] = self._schema_to_columns_map(resolved)
            existing = dict(self._table_columns[table])

        self._require_textual_scope_columns(
            table,
            existing,
            ("source_competition_id", "source_season_id"),
        )
        target_schema = self._cached_table_schema(table)
        self._purge_legacy_null_source_rows_if_present(
            table=table,
            context=context,
            run_id=run_id,
            target_schema=target_schema,
        )
        scope = {
            **self._partition_scope_for_context(table, context),
            "source_competition_id": str(context.source_competition_id),
            "source_season_id": str(context.source_season_id),
        }
        spec = WriteSpec(
            database=self.schema,
            table=table,
            mode="replace_scope",
            natural_key=(),
            scope_filter=scope,
            source="fbref",
            batch_id=run_id,
            min_replace_ratio=1e-9,
            allow_empty_replace=True,
        )
        result: WriteResult = call_pyiceberg_io(
            f"clear_scope {self.schema}.{table}",
            lambda: self.pyiceberg_writer.commit_batch([], spec),
        )
        if result.rows_written != 0:
            raise TypedBronzePersistenceError(
                f"Empty replacement for {table} wrote {result.rows_written} rows"
            )
        return 0

    def persist_schedule(
        self,
        parsed: DatasetParseResult,
        *,
        context: TypedSourceContext,
        run_id: str,
        target_identity: str,
    ) -> Dict[str, int]:
        del target_identity
        action = _persistence_action(parsed)
        if action == "skip":
            return {}
        if action == "clear":
            return {
                "schedule": self._persist_source_partition_empty(
                    table="fbref_schedule",
                    context=context,
                    run_id=run_id,
                )
            }
        assert parsed.frame is not None
        ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)
        count = self._persist_source_partition_frame(
            dataset="schedule",
            table="fbref_schedule",
            frame=parsed.frame,
            context=context,
            run_id=run_id,
            ingested_at=ingested_at,
        )
        return {"schedule": count}

    def persist_match(
        self,
        parsed: MatchParseResult,
        *,
        match_id: str,
        context: TypedSourceContext,
        run_id: str,
        target_identity: str,
    ) -> Dict[str, int]:
        return self.persist_matches(
            [
                TypedMatchPersistItem(
                    parsed=parsed,
                    match_id=match_id,
                    context=context,
                    run_id=run_id,
                    target_identity=target_identity,
                )
            ]
        )[0]

    @staticmethod
    def _validate_match_batch(
        items: Sequence[TypedMatchPersistItem],
    ) -> tuple[_ValidatedMatchPersistItem, ...]:
        match_ids = [str(item.match_id) for item in items]
        target_identities = [str(item.target_identity) for item in items]
        if len(match_ids) != len(set(match_ids)):
            raise TypedBronzeBatchUnsupported(
                "duplicate match_id in typed persistence batch"
            )
        if len(target_identities) != len(set(target_identities)):
            raise TypedBronzeBatchUnsupported(
                "duplicate target_identity in typed persistence batch"
            )

        validated: list[_ValidatedMatchPersistItem] = []
        for item in items:
            errors = [
                name
                for name, dataset in item.parsed.datasets.items()
                if str(
                    getattr(dataset.status, "value", dataset.status)
                ).casefold()
                == DatasetStatus.ERROR.value
            ]
            if item.parsed.has_errors or errors:
                raise MatchPageParseError(
                    "Refusing partial typed persistence; parser errors: "
                    f"{errors}"
                )

            actions: Dict[str, str] = {}
            for name, result in item.parsed.datasets.items():
                action = _persistence_action(result)
                if action == "skip":
                    continue
                if name not in MATCH_DATASET_TABLES:
                    raise TypedBronzePersistenceError(
                        f"No typed Bronze table mapping for {name}"
                    )
                actions[name] = action

            availability_rows = tuple(
                {
                    "match_id": str(item.match_id),
                    "dataset": name,
                    "availability": str(
                        getattr(result.status, "value", result.status)
                    ).casefold(),
                    "reason": result.reason,
                    "source_observed_at": item.parsed.source_observed_at,
                }
                for name, result in item.parsed.datasets.items()
                if str(result.reason or "").casefold()
                not in _NOT_REQUESTED_REASONS
            )
            if not availability_rows:
                raise TypedBronzePersistenceError(
                    "Match parser produced no requested dataset availability"
                )
            validated.append(
                _ValidatedMatchPersistItem(
                    item=item,
                    actions=MappingProxyType(dict(actions)),
                    availability_rows=availability_rows,
                )
            )
        return tuple(validated)

    def _prepare_validated_match_batch(
        self, items: Sequence[_ValidatedMatchPersistItem]
    ) -> _PreparedMatchBatch:
        """Materialize every frame and local schema before any catalog call."""

        ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)
        counts: list[Dict[str, int]] = [{} for _item in items]
        table_writes: list[_PreparedTypedTableWrite] = []
        batch_id = str(items[0].item.run_id)

        for dataset, table in MATCH_DATASET_TABLES.items():
            affected = [
                (index, validated)
                for index, validated in enumerate(items)
                if dataset in validated.actions
            ]
            if not affected:
                continue

            decorated_frames: list[pd.DataFrame] = []
            for index, validated in affected:
                action = validated.actions[dataset]
                if action == "clear":
                    counts[index][dataset] = 0
                    continue
                frame = validated.item.parsed.datasets[dataset].frame
                assert frame is not None
                decorated_frames.append(
                    self._decorate(
                        frame,
                        dataset=dataset,
                        context=validated.item.context,
                        run_id=validated.item.run_id,
                        ingested_at=ingested_at,
                    )
                )
                counts[index][dataset] = len(frame)

            if decorated_frames:
                combined = pd.concat(
                    decorated_frames, ignore_index=True, sort=False
                )
                # Mirror _ensure_table's local conversion now. A bad late
                # dtype or duplicate column must fail before an earlier table
                # can be committed.
                pa.Table.from_pandas(combined, preserve_index=False)
            else:
                combined = None
            table_writes.append(
                _PreparedTypedTableWrite(
                    dataset=dataset,
                    table=table,
                    decorated=combined,
                    affected_match_ids=tuple(
                        str(validated.item.match_id)
                        for _, validated in affected
                    ),
                    batch_id=batch_id,
                )
            )

        availability_frames = [
            self._decorate(
                pd.DataFrame(validated.availability_rows),
                dataset="dataset_availability",
                context=validated.item.context,
                run_id=validated.item.run_id,
                ingested_at=ingested_at,
            )
            for validated in items
        ]
        availability = pd.concat(
            availability_frames, ignore_index=True, sort=False
        )
        # Keep UTC TIMESTAMP columns even when every row in a batch is NULL.
        # A replay of old bytes retains the deadline of the original fetch.
        observed = pd.to_datetime(
            availability["source_observed_at"], utc=True
        ).dt.tz_convert(None)
        availability["source_observed_at"] = observed
        zero_rows = availability["availability"].isin(_CLEAR_TO_EMPTY_STATUSES)
        review = (observed + EMPTY_MATCH_DATA_REVIEW_INTERVAL).where(zero_rows)
        restricted = zero_rows & (
            availability["dataset"].eq("shot_events")
            | availability["availability"].eq(DatasetStatus.RESTRICTED.value)
        )
        availability["review_after"] = review.mask(
            restricted, observed + RESTRICTED_DATA_REVIEW_INTERVAL
        )
        pa.Table.from_pandas(availability, preserve_index=False)
        return _PreparedMatchBatch(
            table_writes=tuple(table_writes),
            availability=availability,
            batch_match_ids=tuple(
                str(validated.item.match_id) for validated in items
            ),
            batch_id=batch_id,
            counts=tuple(dict(item_counts) for item_counts in counts),
        )

    def _persist_validated_match_batch(
        self, items: Sequence[_ValidatedMatchPersistItem]
    ) -> list[Dict[str, int]]:
        prepared = self._prepare_validated_match_batch(items)

        # Complete every metadata/schema preflight before the first live row
        # commit. DDL may be needed for a fresh table, but a later schema or
        # coercion failure cannot follow an earlier dataset replacement.
        target_column_types: Dict[str, Dict[str, str]] = {}
        absent_clear_tables: set[str] = set()
        for write in prepared.table_writes:
            if write.decorated is not None:
                target_column_types[write.table] = self._ensure_table(
                    write.table, write.decorated
                )
                continue
            if write.table in self._absent_tables:
                absent_clear_tables.add(write.table)
                continue
            if write.table not in self._known_tables:
                exists, arrow_schema = pyiceberg_table_exists(
                    self.pyiceberg_writer, self.schema, write.table
                )
                if exists and arrow_schema is not None:
                    self._table_schemas[write.table] = arrow_schema
                    self._table_columns[write.table] = (
                        self._schema_to_columns_map(arrow_schema)
                    )
                    self._known_tables.add(write.table)
                    self._absent_tables.discard(write.table)
                else:
                    self._absent_tables.add(write.table)
                    absent_clear_tables.add(write.table)
            if write.table not in absent_clear_tables:
                target_column_types[write.table] = (
                    self._cached_table_columns(write.table)
                )
        target_column_types[MATCH_AVAILABILITY_TABLE] = self._ensure_table(
            MATCH_AVAILABILITY_TABLE, prepared.availability
        )

        for write in prepared.table_writes:
            if write.table in absent_clear_tables:
                continue
            self._require_textual_scope_columns(
                write.table,
                target_column_types[write.table],
                ("match_id",),
            )
        self._require_textual_scope_columns(
            MATCH_AVAILABILITY_TABLE,
            target_column_types[MATCH_AVAILABILITY_TABLE],
            ("match_id", "dataset"),
        )

        normalized_by_table: Dict[str, list[dict[str, Any]]] = {}
        for write in prepared.table_writes:
            if write.decorated is not None:
                target_schema = self._cached_table_schema(write.table)
                rows = dataframe_to_normalized_rows(
                    write.decorated, target_schema
                )
                _validate_rows_against_arrow_schema(rows, target_schema)
                normalized_by_table[write.table] = rows

        availability_schema = self._cached_table_schema(
            MATCH_AVAILABILITY_TABLE
        )
        availability_rows = dataframe_to_normalized_rows(
            prepared.availability, availability_schema
        )
        _validate_rows_against_arrow_schema(
            availability_rows, availability_schema
        )

        match_contexts = {
            str(validated.item.match_id): validated.item.context
            for validated in items
        }

        for write in prepared.table_writes:
            if write.table in absent_clear_tables:
                continue
            self._commit_match_dataset_table(
                table=write.table,
                rows=normalized_by_table.get(write.table, []),
                affected_match_ids=write.affected_match_ids,
                match_contexts=match_contexts,
                batch_id=write.batch_id,
            )

        # Independent typed completion evidence remains the final Iceberg
        # commit. upsert_scope updates requested (match_id, dataset) pairs
        # while preserving any unrequested dataset rows and neighbor matches.
        self._commit_match_availability_table(
            rows=availability_rows,
            batch_match_ids=prepared.batch_match_ids,
            match_contexts=match_contexts,
            batch_id=prepared.batch_id,
        )
        return [dict(item_counts) for item_counts in prepared.counts]

    def _scan_existing_match_ids(
        self,
        *,
        table: str,
        match_ids: Sequence[str],
        match_contexts: Mapping[str, TypedSourceContext],
    ) -> set[str]:
        grouped: dict[tuple[tuple[str, Any], ...], list[str]] = {}
        for mid in match_ids:
            part_items = tuple(
                sorted(
                    self._partition_scope_for_context(
                        table, match_contexts[mid]
                    ).items()
                )
            )
            grouped.setdefault(part_items, []).append(mid)

        existing_ids: set[str] = set()
        for part_items, group_mids in grouped.items():
            in_filters: Dict[str, Sequence[Any]] = {
                col: [val] for col, val in part_items
            }
            in_filters["match_id"] = group_mids
            existing_tuples = scan_existing_tuples_for_in_filter(
                self.pyiceberg_writer,
                self.schema,
                table,
                in_filters=in_filters,
                select_columns=("match_id",),
            )
            existing_ids.update(t[0] for t in existing_tuples)
        return existing_ids

    def _commit_match_dataset_table(
        self,
        *,
        table: str,
        rows: list[dict[str, Any]],
        affected_match_ids: Sequence[str],
        match_contexts: Mapping[str, TypedSourceContext],
        batch_id: str,
    ) -> None:
        existing_ids = self._scan_existing_match_ids(
            table=table,
            match_ids=affected_match_ids,
            match_contexts=match_contexts,
        )

        rows_by_match: dict[str, list[dict[str, Any]]] = {
            mid: [] for mid in affected_match_ids
        }
        for row in rows:
            mid = str(row["match_id"])
            rows_by_match.setdefault(mid, []).append(row)

        new_rows: list[dict[str, Any]] = []
        replace_by_partition: dict[
            tuple[tuple[str, Any], ...],
            list[tuple[Mapping[str, Any], list[dict[str, Any]]]],
        ] = {}
        for mid in affected_match_ids:
            match_rows = rows_by_match.get(mid, [])
            if mid in existing_ids:
                part_scope = self._partition_scope_for_context(
                    table, match_contexts[mid]
                )
                replace_scope = {
                    **part_scope,
                    "match_id": mid,
                }
                replace_by_partition.setdefault(
                    tuple(sorted(part_scope.items())), []
                ).append((replace_scope, match_rows))
            elif match_rows:
                new_rows.extend(match_rows)

        if new_rows:
            append_spec = WriteSpec(
                database=self.schema,
                table=table,
                mode="append",
                natural_key=(),
                scope_filter={},
                source="fbref",
                batch_id=batch_id,
            )
            res: WriteResult = call_pyiceberg_io(
                f"append {self.schema}.{table}",
                lambda: self.pyiceberg_writer.commit_batch(
                    new_rows, append_spec
                ),
            )
            if not res.skipped_idempotent and res.rows_written != len(new_rows):
                raise TypedBronzePersistenceError(
                    f"Row count mismatch for {table}: "
                    f"written={res.rows_written}, expected={len(new_rows)}"
                )

        for replace_items in replace_by_partition.values():
            self._commit_batched_replace_scopes(
                table=table,
                scope_items=replace_items,
                batch_id=batch_id,
            )

    def _commit_batched_replace_scopes(
        self,
        *,
        table: str,
        scope_items: Sequence[tuple[Mapping[str, Any], list[dict[str, Any]]]],
        batch_id: str,
    ) -> None:
        """Atomically delete and rewrite multiple disjoint scopes in one snapshot."""

        if not scope_items:
            return
        if len(scope_items) == 1 or not callable(
            getattr(self.pyiceberg_writer, "load_table", None)
        ):
            for scope_filter, scope_rows in scope_items:
                replace_spec = WriteSpec(
                    database=self.schema,
                    table=table,
                    mode="replace_scope",
                    natural_key=(),
                    scope_filter=scope_filter,
                    source="fbref",
                    batch_id=batch_id,
                    min_replace_ratio=1e-9,
                    allow_empty_replace=True,
                )
                res: WriteResult = call_pyiceberg_io(
                    f"replace_scope {self.schema}.{table}",
                    lambda r=scope_rows, sp=replace_spec: self.pyiceberg_writer.commit_batch(
                        r, sp
                    ),
                )
                if not res.skipped_idempotent and res.rows_written != len(scope_rows):
                    raise TypedBronzePersistenceError(
                        f"Row count mismatch for {table}: "
                        f"written={res.rows_written}, expected={len(scope_rows)}"
                    )
            return

        from pyiceberg.exceptions import CommitFailedException
        from pyiceberg.expressions import Or
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        combined_rows: list[dict[str, Any]] = []
        for _scope_filter, scope_rows in scope_items:
            combined_rows.extend(scope_rows)

        delete_expr = functools.reduce(
            Or,
            (
                scope_filter_expression(scope_filter)
                for scope_filter, _scope_rows in scope_items
            ),
        )
        props = {
            "dpf.source": "fbref",
            "dpf.operation": "replace-scope",
            "dpf.batch_id": batch_id,
        }
        max_attempts = max(
            1, int(getattr(self.pyiceberg_writer, "_max_commit_retries", 5))
        )
        retry_base = float(getattr(self.pyiceberg_writer, "_retry_base_seconds", 0.5))
        retry_cap = float(getattr(self.pyiceberg_writer, "_retry_cap_seconds", 8.0))
        sleep_fn = getattr(self.pyiceberg_writer, "_sleep", None)

        def _commit() -> None:
            for attempt in range(max_attempts):
                target = self.pyiceberg_writer.load_table(self.schema, table)
                target_pa_schema = schema_to_pyarrow(target.schema())
                aligned_arrow = rows_to_aligned_arrow(combined_rows, target_pa_schema)
                existing_arrow = target.scan(row_filter=delete_expr).to_arrow()
                existing_count = existing_arrow.num_rows
                if existing_count == 0 and aligned_arrow.num_rows == 0:
                    return
                if (
                    existing_count == aligned_arrow.num_rows
                    and existing_count > 0
                    and _canonical_arrow_rows(
                        existing_arrow, ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS
                    )
                    == _canonical_arrow_rows(
                        aligned_arrow, ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS
                    )
                ):
                    return
                try:
                    with warnings.catch_warnings():
                        warnings.filterwarnings(
                            "ignore",
                            message="Delete operation did not match any records",
                            category=UserWarning,
                        )
                        if existing_count == 0:
                            target.append(aligned_arrow, snapshot_properties=props)
                        elif aligned_arrow.num_rows == 0:
                            target.delete(delete_expr, snapshot_properties=props)
                        else:
                            target.overwrite(
                                aligned_arrow,
                                overwrite_filter=delete_expr,
                                snapshot_properties=props,
                            )
                    return
                except CommitFailedException:
                    if attempt + 1 >= max_attempts:
                        raise
                    if callable(sleep_fn) and retry_base > 0:
                        sleep_fn(min(retry_cap, retry_base * (2**attempt)))

        call_pyiceberg_io(
            f"replace_scopes {self.schema}.{table}",
            _commit,
        )

    def _commit_single_match_availability_upsert(
        self,
        *,
        scope_filter: Mapping[str, Any],
        match_rows: list[dict[str, Any]],
        batch_id: str,
    ) -> None:
        upsert_spec = WriteSpec(
            database=self.schema,
            table=MATCH_AVAILABILITY_TABLE,
            mode="upsert_scope",
            natural_key=("match_id", "dataset"),
            scope_filter=scope_filter,
            source="fbref",
            batch_id=batch_id,
            compare_ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS,
        )
        upsert_res: WriteResult = call_pyiceberg_io(
            f"upsert_scope {self.schema}.{MATCH_AVAILABILITY_TABLE}",
            lambda: self.pyiceberg_writer.commit_batch(match_rows, upsert_spec),
        )
        if (
            not upsert_res.skipped_idempotent
            and upsert_res.rows_written < upsert_res.rows_deduped
        ):
            raise TypedBronzePersistenceError(
                f"Row count mismatch for {MATCH_AVAILABILITY_TABLE}: "
                f"written={upsert_res.rows_written}, expected>={upsert_res.rows_deduped}"
            )

    def _commit_match_availability_table(
        self,
        *,
        rows: list[dict[str, Any]],
        batch_match_ids: Sequence[str],
        match_contexts: Mapping[str, TypedSourceContext],
        batch_id: str,
    ) -> None:
        existing_ids = self._scan_existing_match_ids(
            table=MATCH_AVAILABILITY_TABLE,
            match_ids=batch_match_ids,
            match_contexts=match_contexts,
        )

        rows_by_match: dict[str, list[dict[str, Any]]] = {
            mid: [] for mid in batch_match_ids
        }
        for row in rows:
            mid = str(row["match_id"])
            rows_by_match.setdefault(mid, []).append(row)

        new_rows: list[dict[str, Any]] = []
        upsert_ids: list[str] = []
        for mid in batch_match_ids:
            if mid in existing_ids:
                upsert_ids.append(mid)
            else:
                new_rows.extend(rows_by_match.get(mid, []))

        if new_rows:
            deduped_new_rows = deduplicate_rows(
                new_rows,
                ("match_id", "dataset"),
                ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS,
            )
            append_spec = WriteSpec(
                database=self.schema,
                table=MATCH_AVAILABILITY_TABLE,
                mode="append",
                natural_key=(),
                scope_filter={},
                source="fbref",
                batch_id=batch_id,
                compare_ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS,
            )
            append_res: WriteResult = call_pyiceberg_io(
                f"append {self.schema}.{MATCH_AVAILABILITY_TABLE}",
                lambda: self.pyiceberg_writer.commit_batch(
                    deduped_new_rows, append_spec
                ),
            )
            if (
                not append_res.skipped_idempotent
                and append_res.rows_written != len(deduped_new_rows)
            ):
                raise TypedBronzePersistenceError(
                    f"Row count mismatch for {MATCH_AVAILABILITY_TABLE}: "
                    f"written={append_res.rows_written}, expected={len(deduped_new_rows)}"
                )

        if not upsert_ids:
            return

        grouped_scopes: dict[
            tuple[tuple[str, Any], ...],
            list[tuple[Mapping[str, Any], list[dict[str, Any]]]],
        ] = {}
        for mid in upsert_ids:
            part_scope = self._partition_scope_for_context(
                MATCH_AVAILABILITY_TABLE, match_contexts[mid]
            )
            scope_filter = {
                **part_scope,
                "match_id": mid,
            }
            grouped_scopes.setdefault(tuple(sorted(part_scope.items())), []).append(
                (scope_filter, rows_by_match.get(mid, []))
            )
        if len(upsert_ids) > 1 and callable(
            getattr(self.pyiceberg_writer, "commit_upsert_scopes", None)
        ):
            for group in grouped_scopes.values():
                if len(group) == 1:
                    scope_filter, match_rows = group[0]
                    self._commit_single_match_availability_upsert(
                        scope_filter=scope_filter,
                        match_rows=match_rows,
                        batch_id=batch_id,
                    )
                    continue
                upsert_res: WriteResult = call_pyiceberg_io(
                    f"upsert_scopes {self.schema}.{MATCH_AVAILABILITY_TABLE}",
                    lambda g=group: self.pyiceberg_writer.commit_upsert_scopes(
                        g,
                        database=self.schema,
                        table=MATCH_AVAILABILITY_TABLE,
                        natural_key=("match_id", "dataset"),
                        source="fbref",
                        batch_id=batch_id,
                        compare_ignore_columns=DEFAULT_COMPARE_IGNORE_COLUMNS,
                    ),
                )
                if (
                    not upsert_res.skipped_idempotent
                    and upsert_res.rows_written <= 0
                ):
                    raise TypedBronzePersistenceError(
                        f"Row count mismatch for {MATCH_AVAILABILITY_TABLE}: "
                        f"written={upsert_res.rows_written}, expected>0"
                    )
            return

        for group in grouped_scopes.values():
            for scope_filter, match_rows in group:
                self._commit_single_match_availability_upsert(
                    scope_filter=scope_filter,
                    match_rows=match_rows,
                    batch_id=batch_id,
                )

    def persist_matches(
        self, items: Sequence[TypedMatchPersistItem]
    ) -> list[Dict[str, int]]:
        """Persist a validated match cohort directly via PyIcebergBronzeWriter."""

        materialized = tuple(items)
        if not materialized:
            return []
        validated = self._validate_match_batch(materialized)
        return self._persist_validated_match_batch(validated)

    def _commit_null_season_target_scope(
        self,
        *,
        table: str,
        source_target_id: str,
        context: Optional[TypedSourceContext],
        incoming_rows: list[dict[str, Any]],
        run_id: str,
    ) -> None:
        """Replace `(source_target_id, source_season_id IS NULL)` while preserving dated editions."""

        target_scope = {"source_target_id": source_target_id}
        if context is not None:
            target_scope["source_competition_id"] = str(
                context.source_competition_id
            )
        existing_arrow = call_pyiceberg_io(
            f"scan_table null_season {self.schema}.{table}",
            lambda: self.pyiceberg_writer.scan_table(
                self.schema,
                table,
                row_filter=target_scope,
            ),
        )
        kept = [
            {
                k: normalize_python_scalar(v)
                for k, v in row.items()
            }
            for row in existing_arrow.to_pylist()
            if row.get("source_season_id") is not None
        ]
        combined = kept + incoming_rows
        spec = WriteSpec(
            database=self.schema,
            table=table,
            mode="replace_scope",
            natural_key=(),
            scope_filter=target_scope,
            source="fbref",
            batch_id=run_id,
            min_replace_ratio=1e-9,
            allow_empty_replace=True,
        )
        null_res: WriteResult = call_pyiceberg_io(
            f"replace_scope null_season {self.schema}.{table}",
            lambda: self.pyiceberg_writer.commit_batch(combined, spec),
        )
        if not null_res.skipped_idempotent and null_res.rows_written != len(combined):
            raise TypedBronzePersistenceError(
                f"Incomplete write for {table}: {null_res.rows_written} of {len(combined)}"
            )

    def _prepare_table_snapshot_frame(
        self,
        result: DatasetParseResult,
        *,
        source_target_id: str,
        season_id: Optional[str],
        context: Optional[TypedSourceContext],
        run_id: str,
        ingested_at: datetime,
    ) -> pd.DataFrame:
        dataset = result.dataset
        frame = result.frame
        assert frame is not None
        if context is None:
            native_seasons = frame["source_season_id"]
            same_edition = (
                native_seasons.isna()
                if season_id is None
                else native_seasons.eq(season_id).fillna(False)
            )
            if not same_edition.all():
                raise TypedBronzePersistenceError(
                    "Roster rows belong to a different edition"
                )
            frame = frame.copy()
            frame["league"] = frame["source_competition_id"].map(
                lambda cid: (
                    compatibility_league_alias(str(cid))
                    if pd.notna(cid)
                    else None
                )
            ).astype("string")
            year = _legacy_season_year(season_id)
            frame["season"] = pd.Series(year, index=frame.index, dtype="Int64")
        frame = self._decorate(
            frame,
            dataset=dataset,
            context=context,
            run_id=run_id,
            ingested_at=ingested_at,
        )
        frame["source_target_id"] = pd.Series(
            source_target_id, index=frame.index, dtype="string"
        )
        frame["source_season_id"] = pd.Series(
            season_id, index=frame.index, dtype="string"
        )
        if context is not None:
            frame["source_competition_id"] = pd.Series(
                context.source_competition_id,
                index=frame.index,
                dtype="string",
            )
        return frame

    def persist_squad_rosters(
        self, items: Sequence[TypedSquadRosterPersistItem]
    ) -> list[Dict[str, int]]:
        """Persist a cohort of squad roster pages in batched Iceberg commits."""

        materialized = tuple(items)
        if not materialized:
            return []
        for item in materialized:
            if item.result.dataset != "squad_roster" or not item.source_target_id:
                raise TypedBronzePersistenceError(
                    "Source table snapshot requires dataset and target identity"
                )

        if len(materialized) == 1 or not callable(
            getattr(self.pyiceberg_writer, "load_table", None)
        ):
            return [
                self.persist_table_snapshot(
                    item.result,
                    source_target_id=item.source_target_id,
                    season_id=item.season_id,
                    context=item.context,
                    run_id=item.run_id,
                )
                for item in materialized
            ]

        seen_keys: set[tuple[str, Optional[str]]] = set()
        for item in materialized:
            key = (item.source_target_id, item.season_id)
            if key in seen_keys:
                return [
                    self.persist_table_snapshot(
                        it.result,
                        source_target_id=it.source_target_id,
                        season_id=it.season_id,
                        context=it.context,
                        run_id=it.run_id,
                    )
                    for it in materialized
                ]
            seen_keys.add(key)

        counts_by_idx: dict[int, Dict[str, int]] = {}
        prepared_writes: list[tuple[int, TypedSquadRosterPersistItem, pd.DataFrame]] = []
        clear_items: list[tuple[int, TypedSquadRosterPersistItem]] = []
        fallback_items: list[tuple[int, TypedSquadRosterPersistItem]] = []
        ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)

        for idx, item in enumerate(materialized):
            action = _persistence_action(item.result)
            if action == "skip":
                counts_by_idx[idx] = {}
                continue
            if item.context is not None or item.season_id is None:
                fallback_items.append((idx, item))
                continue
            if action == "clear":
                clear_items.append((idx, item))
                continue
            frame = self._prepare_table_snapshot_frame(
                item.result,
                source_target_id=item.source_target_id,
                season_id=item.season_id,
                context=None,
                run_id=item.run_id,
                ingested_at=ingested_at,
            )
            self._ensure_table(
                SQUAD_ROSTER_TABLE, frame, schema=FBREF_SQUAD_ROSTER_SCHEMA
            )
            prepared_writes.append((idx, item, frame))

        batchable_exist_checks = [*[(idx, item) for idx, item, _ in prepared_writes], *clear_items]
        if batchable_exist_checks:
            if not prepared_writes and SQUAD_ROSTER_TABLE in self._absent_tables:
                for idx, _item in clear_items:
                    counts_by_idx[idx] = {"squad_roster": 0}
                clear_items = []
                batchable_exist_checks = []
            elif not prepared_writes and SQUAD_ROSTER_TABLE not in self._known_tables:
                exists, arrow_schema = pyiceberg_table_exists(
                    self.pyiceberg_writer, self.schema, SQUAD_ROSTER_TABLE
                )
                if not exists or arrow_schema is None:
                    self._absent_tables.add(SQUAD_ROSTER_TABLE)
                    for idx, _item in clear_items:
                        counts_by_idx[idx] = {"squad_roster": 0}
                    clear_items = []
                    batchable_exist_checks = []
                else:
                    self._table_schemas[SQUAD_ROSTER_TABLE] = arrow_schema
                    self._table_columns[SQUAD_ROSTER_TABLE] = (
                        self._schema_to_columns_map(arrow_schema)
                    )
                    self._known_tables.add(SQUAD_ROSTER_TABLE)
                    self._absent_tables.discard(SQUAD_ROSTER_TABLE)

        if batchable_exist_checks:
            self._require_textual_scope_columns(
                SQUAD_ROSTER_TABLE,
                self._cached_table_columns(SQUAD_ROSTER_TABLE),
                ("source_target_id", "source_season_id"),
            )
            target_schema = self._cached_table_schema(SQUAD_ROSTER_TABLE)

            # Prune existing scan strictly by season (never league) because a squad
            # with context=None can span multiple competitions or legacy rows (#2760).
            grouped: dict[
                tuple[tuple[str, Any], ...], list[TypedSquadRosterPersistItem]
            ] = {}
            for _idx, item in batchable_exist_checks:
                part_scope = self._table_snapshot_partition_scope(
                    SQUAD_ROSTER_TABLE,
                    season_id=item.season_id,
                    context=None,
                )
                grouped.setdefault(tuple(sorted(part_scope.items())), []).append(item)

            existing_keys: set[tuple[str, str]] = set()
            for part_items, group_items in grouped.items():
                in_filters: Dict[str, Sequence[Any]] = {
                    col: [val] for col, val in part_items
                }
                in_filters["source_target_id"] = list(
                    dict.fromkeys(it.source_target_id for it in group_items)
                )
                in_filters["source_season_id"] = list(
                    dict.fromkeys(str(it.season_id) for it in group_items)
                )
                existing_tuples = scan_existing_tuples_for_in_filter(
                    self.pyiceberg_writer,
                    self.schema,
                    SQUAD_ROSTER_TABLE,
                    in_filters=in_filters,
                    select_columns=("source_target_id", "source_season_id"),
                )
                existing_keys.update((str(t[0]), str(t[1])) for t in existing_tuples)

            new_rows: list[dict[str, Any]] = []
            replace_by_partition: dict[
                tuple[tuple[str, Any], ...],
                list[tuple[Mapping[str, Any], list[dict[str, Any]]]],
            ] = {}
            batch_id = batchable_exist_checks[-1][1].run_id

            for idx, item, frame in prepared_writes:
                rows = dataframe_to_normalized_rows(frame, target_schema)
                _validate_rows_against_arrow_schema(rows, target_schema)
                counts_by_idx[idx] = {item.result.dataset: len(rows)}
                key = (item.source_target_id, str(item.season_id))
                if key in existing_keys:
                    part_scope = self._table_snapshot_partition_scope(
                        SQUAD_ROSTER_TABLE,
                        season_id=item.season_id,
                        context=None,
                    )
                    non_null_scope = {
                        **part_scope,
                        "source_target_id": item.source_target_id,
                        "source_season_id": str(item.season_id),
                    }
                    replace_by_partition.setdefault(
                        tuple(sorted(part_scope.items())), []
                    ).append((non_null_scope, rows))
                else:
                    new_rows.extend(rows)

            for idx, item in clear_items:
                counts_by_idx[idx] = {item.result.dataset: 0}
                key = (item.source_target_id, str(item.season_id))
                if key in existing_keys:
                    part_scope = self._table_snapshot_partition_scope(
                        SQUAD_ROSTER_TABLE,
                        season_id=item.season_id,
                        context=None,
                    )
                    non_null_scope = {
                        **part_scope,
                        "source_target_id": item.source_target_id,
                        "source_season_id": str(item.season_id),
                    }
                    replace_by_partition.setdefault(
                        tuple(sorted(part_scope.items())), []
                    ).append((non_null_scope, []))

            if new_rows:
                append_spec = WriteSpec(
                    database=self.schema,
                    table=SQUAD_ROSTER_TABLE,
                    mode="append",
                    natural_key=(),
                    scope_filter={},
                    source="fbref",
                    batch_id=batch_id,
                )
                append_res: WriteResult = call_pyiceberg_io(
                    f"append {self.schema}.{SQUAD_ROSTER_TABLE}",
                    lambda: self.pyiceberg_writer.commit_batch(
                        new_rows, append_spec
                    ),
                )
                if (
                    not append_res.skipped_idempotent
                    and append_res.rows_written != len(new_rows)
                ):
                    raise TypedBronzePersistenceError(
                        f"Incomplete write for {SQUAD_ROSTER_TABLE}: "
                        f"{append_res.rows_written} of {len(new_rows)}"
                    )

            for replace_items in replace_by_partition.values():
                self._commit_batched_replace_scopes(
                    table=SQUAD_ROSTER_TABLE,
                    scope_items=replace_items,
                    batch_id=batch_id,
                )

        for idx, item in fallback_items:
            counts_by_idx[idx] = self.persist_table_snapshot(
                item.result,
                source_target_id=item.source_target_id,
                season_id=item.season_id,
                context=item.context,
                run_id=item.run_id,
            )

        return [counts_by_idx[idx] for idx in range(len(materialized))]

    def persist_table_snapshot(
        self,
        result: DatasetParseResult,
        *,
        source_target_id: str,
        season_id: Optional[str],
        context: Optional[TypedSourceContext],
        run_id: str,
    ) -> Dict[str, int]:
        """Replace this source page's edition directly via PyIcebergBronzeWriter."""

        dataset = result.dataset
        tables = {
            "squad_roster": (SQUAD_ROSTER_TABLE, FBREF_SQUAD_ROSTER_SCHEMA),
            "standings": (
                SEASON_DATASET_TABLES["standings"],
                FBREF_STANDINGS_SCHEMA,
            ),
        }
        if dataset not in tables or not source_target_id:
            raise TypedBronzePersistenceError(
                "Source table snapshot requires dataset and target identity"
            )
        if dataset == "standings" and (
            context is None or context.source_season_id != season_id
        ):
            raise TypedBronzePersistenceError(
                "Standings require source competition and season"
            )
        action = _persistence_action(result)
        if action == "skip":
            return {}
        table, schema = tables[dataset]
        scope_columns = ["source_target_id", "source_season_id"]
        if context is not None:
            scope_columns.append("source_competition_id")

        if action == "clear":
            if table in self._absent_tables:
                return {dataset: 0}
            if table not in self._known_tables:
                exists, arrow_schema = pyiceberg_table_exists(
                    self.pyiceberg_writer, self.schema, table
                )
                if not exists or arrow_schema is None:
                    self._absent_tables.add(table)
                    return {dataset: 0}
                self._table_schemas[table] = arrow_schema
                self._table_columns[table] = self._schema_to_columns_map(
                    arrow_schema
                )
                self._known_tables.add(table)
                self._absent_tables.discard(table)
            self._require_textual_scope_columns(
                table, self._cached_table_columns(table), tuple(scope_columns)
            )
            if season_id is None:
                self._commit_null_season_target_scope(
                    table=table,
                    source_target_id=source_target_id,
                    context=context,
                    incoming_rows=[],
                    run_id=run_id,
                )
                return {dataset: 0}
            non_null_scope = {
                **self._table_snapshot_partition_scope(
                    table,
                    season_id=season_id,
                    context=context,
                ),
                "source_target_id": source_target_id,
                "source_season_id": str(season_id),
            }
            if context is not None:
                non_null_scope["source_competition_id"] = str(
                    context.source_competition_id
                )
            clear_spec = WriteSpec(
                database=self.schema,
                table=table,
                mode="replace_scope",
                natural_key=(),
                scope_filter=non_null_scope,
                source="fbref",
                batch_id=run_id,
                min_replace_ratio=1e-9,
                allow_empty_replace=True,
            )
            call_pyiceberg_io(
                f"clear_scope {self.schema}.{table}",
                lambda: self.pyiceberg_writer.commit_batch([], clear_spec),
            )
            return {dataset: 0}

        frame = self._prepare_table_snapshot_frame(
            result,
            source_target_id=source_target_id,
            season_id=season_id,
            context=context,
            run_id=run_id,
            ingested_at=datetime.now(timezone.utc).replace(tzinfo=None),
        )
        target_types = self._ensure_table(table, frame, schema=schema)
        self._require_textual_scope_columns(
            table, target_types, tuple(scope_columns)
        )
        target_schema = self._cached_table_schema(table)
        rows = dataframe_to_normalized_rows(frame, target_schema)
        _validate_rows_against_arrow_schema(rows, target_schema)

        if season_id is None:
            self._commit_null_season_target_scope(
                table=table,
                source_target_id=source_target_id,
                context=context,
                incoming_rows=rows,
                run_id=run_id,
            )
            return {dataset: len(rows)}

        non_null_scope = {
            **self._table_snapshot_partition_scope(
                table,
                season_id=season_id,
                context=context,
            ),
            "source_target_id": source_target_id,
            "source_season_id": str(season_id),
        }
        if context is not None:
            non_null_scope["source_competition_id"] = str(
                context.source_competition_id
            )
        spec = WriteSpec(
            database=self.schema,
            table=table,
            mode="replace_scope",
            natural_key=(),
            scope_filter=non_null_scope,
            source="fbref",
            batch_id=run_id,
            min_replace_ratio=1e-9,
            allow_empty_replace=True,
        )
        res: WriteResult = call_pyiceberg_io(
            f"replace_scope {self.schema}.{table}",
            lambda: self.pyiceberg_writer.commit_batch(rows, spec),
        )
        if not res.skipped_idempotent and res.rows_written != len(rows):
            raise TypedBronzePersistenceError(
                f"Incomplete write for {table}: {res.rows_written} of {len(rows)}"
            )
        return {dataset: len(rows)}

    def persist_source_partition_batch(
        self, items: Sequence[TypedSourcePartitionPersistItem]
    ) -> list[Dict[str, int]]:
        """Persist a cohort of schedule and season-stats datasets in batched Iceberg commits."""

        materialized = tuple(items)
        if not materialized:
            return []
        counts_by_idx: list[Dict[str, int]] = [{} for _ in materialized]
        by_table: dict[str, list[tuple[int, TypedSourcePartitionPersistItem, str]]] = {}
        standings_items: list[tuple[int, TypedSourcePartitionPersistItem]] = []
        ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)

        for idx, item in enumerate(materialized):
            action = _persistence_action(item.result)
            if action == "skip":
                continue
            if item.dataset == "standings":
                standings_items.append((idx, item))
                continue
            by_table.setdefault(item.table, []).append((idx, item, action))

        for table, table_entries in by_table.items():
            # Duplicate (comp, season) keys within one batch fall back sequentially
            # so later observations win deterministically.
            keys_seen: set[tuple[str, str]] = set()
            has_duplicate = False
            for _idx, item, _action in table_entries:
                key = (
                    str(item.context.source_competition_id),
                    str(item.context.source_season_id),
                )
                if key in keys_seen:
                    has_duplicate = True
                    break
                keys_seen.add(key)

            if has_duplicate or not callable(
                getattr(self.pyiceberg_writer, "load_table", None)
            ):
                for idx, item, action in table_entries:
                    if action == "clear":
                        counts_by_idx[idx][item.dataset] = (
                            self._persist_source_partition_empty(
                                table=table,
                                context=item.context,
                                run_id=item.run_id,
                            )
                        )
                    else:
                        assert item.result.frame is not None
                        counts_by_idx[idx][item.dataset] = (
                            self._persist_source_partition_frame(
                                dataset=item.dataset,
                                table=table,
                                frame=item.result.frame,
                                context=item.context,
                                run_id=item.run_id,
                                ingested_at=ingested_at,
                            )
                        )
                continue

            prepared_writes: list[
                tuple[int, TypedSourcePartitionPersistItem, pd.DataFrame]
            ] = []
            clear_entries: list[tuple[int, TypedSourcePartitionPersistItem]] = []
            for idx, item, action in table_entries:
                if action == "clear":
                    clear_entries.append((idx, item))
                    continue
                assert item.result.frame is not None
                decorated = self._decorate(
                    item.result.frame,
                    dataset=item.dataset,
                    context=item.context,
                    run_id=item.run_id,
                    ingested_at=ingested_at,
                )
                self._ensure_table(table, decorated)
                prepared_writes.append((idx, item, decorated))

            if not prepared_writes:
                if table in self._absent_tables:
                    for idx, item in clear_entries:
                        counts_by_idx[idx][item.dataset] = 0
                    continue
                if table not in self._known_tables:
                    exists, arrow_schema = pyiceberg_table_exists(
                        self.pyiceberg_writer, self.schema, table
                    )
                    if not exists or arrow_schema is None:
                        self._absent_tables.add(table)
                        for idx, item in clear_entries:
                            counts_by_idx[idx][item.dataset] = 0
                        continue
                    self._table_schemas[table] = arrow_schema
                    self._table_columns[table] = self._schema_to_columns_map(
                        arrow_schema
                    )
                    self._known_tables.add(table)
                    self._absent_tables.discard(table)

            target_types = self._cached_table_columns(table)
            missing_source_cols = [
                col
                for col in ("source_competition_id", "source_season_id")
                if col.casefold() not in target_types
            ]
            if missing_source_cols:
                current_schema = self._cached_table_schema(table)
                evolved_desired = pa.schema(
                    [
                        *current_schema,
                        *(
                            pa.field(col, pa.string(), nullable=True)
                            for col in missing_source_cols
                        ),
                    ]
                )
                resolved = ensure_and_evolve_pyiceberg_table(
                    self.pyiceberg_writer,
                    self.schema,
                    table,
                    evolved_desired,
                    known_existing=True,
                )
                self._table_schemas[table] = resolved
                self._table_columns[table] = self._schema_to_columns_map(resolved)
                target_types = dict(self._table_columns[table])

            self._require_textual_scope_columns(
                table,
                target_types,
                ("source_competition_id", "source_season_id"),
            )
            target_schema = self._cached_table_schema(table)

            all_entries = [
                *[(idx, item) for idx, item, _frame in prepared_writes],
                *clear_entries,
            ]
            purged_partitions: set[tuple[str, int]] = set()
            for _idx, item in all_entries:
                if item.context.season is None:
                    continue
                pk = (str(item.context.league), int(item.context.season))
                if pk in purged_partitions:
                    continue
                purged_partitions.add(pk)
                self._purge_legacy_null_source_rows_if_present(
                    table=table,
                    context=item.context,
                    run_id=item.run_id,
                    target_schema=target_schema,
                )

            grouped: dict[
                tuple[tuple[str, Any], ...],
                list[TypedSourcePartitionPersistItem],
            ] = {}
            for _idx, item in all_entries:
                part_scope = self._partition_scope_for_context(table, item.context)
                grouped.setdefault(tuple(sorted(part_scope.items())), []).append(item)

            existing_keys: set[tuple[str, str]] = set()
            for part_items, group_items in grouped.items():
                in_filters: Dict[str, Sequence[Any]] = {
                    col: [val] for col, val in part_items
                }
                in_filters["source_competition_id"] = list(
                    dict.fromkeys(
                        str(it.context.source_competition_id) for it in group_items
                    )
                )
                in_filters["source_season_id"] = list(
                    dict.fromkeys(
                        str(it.context.source_season_id) for it in group_items
                    )
                )
                existing_tuples = scan_existing_tuples_for_in_filter(
                    self.pyiceberg_writer,
                    self.schema,
                    table,
                    in_filters=in_filters,
                    select_columns=("source_competition_id", "source_season_id"),
                )
                existing_keys.update((str(t[0]), str(t[1])) for t in existing_tuples)

            new_rows: list[dict[str, Any]] = []
            replace_by_partition: dict[
                tuple[tuple[str, Any], ...],
                list[tuple[Mapping[str, Any], list[dict[str, Any]]]],
            ] = {}
            batch_id = str(all_entries[-1][1].run_id)

            for idx, item, decorated in prepared_writes:
                rows = dataframe_to_normalized_rows(decorated, target_schema)
                _validate_rows_against_arrow_schema(rows, target_schema)
                counts_by_idx[idx][item.dataset] = len(rows)
                key = (
                    str(item.context.source_competition_id),
                    str(item.context.source_season_id),
                )
                if key in existing_keys:
                    part_scope = self._partition_scope_for_context(
                        table, item.context
                    )
                    scope = {
                        **part_scope,
                        "source_competition_id": key[0],
                        "source_season_id": key[1],
                    }
                    replace_by_partition.setdefault(
                        tuple(sorted(part_scope.items())), []
                    ).append((scope, rows))
                else:
                    new_rows.extend(rows)

            for idx, item in clear_entries:
                counts_by_idx[idx][item.dataset] = 0
                key = (
                    str(item.context.source_competition_id),
                    str(item.context.source_season_id),
                )
                if key in existing_keys:
                    part_scope = self._partition_scope_for_context(
                        table, item.context
                    )
                    scope = {
                        **part_scope,
                        "source_competition_id": key[0],
                        "source_season_id": key[1],
                    }
                    replace_by_partition.setdefault(
                        tuple(sorted(part_scope.items())), []
                    ).append((scope, []))

            if new_rows:
                append_spec = WriteSpec(
                    database=self.schema,
                    table=table,
                    mode="append",
                    natural_key=(),
                    scope_filter={},
                    source="fbref",
                    batch_id=batch_id,
                )
                append_res: WriteResult = call_pyiceberg_io(
                    f"append {self.schema}.{table}",
                    lambda r=new_rows, sp=append_spec: self.pyiceberg_writer.commit_batch(
                        r, sp
                    ),
                )
                if (
                    not append_res.skipped_idempotent
                    and append_res.rows_written != len(new_rows)
                ):
                    raise TypedBronzePersistenceError(
                        f"Row count mismatch for {table}: "
                        f"written={append_res.rows_written}, expected={len(new_rows)}"
                    )

            for replace_items in replace_by_partition.values():
                self._commit_batched_replace_scopes(
                    table=table,
                    scope_items=replace_items,
                    batch_id=batch_id,
                )

        if standings_items:
            standings_counts = self.persist_standings_snapshots(
                [item for _idx, item in standings_items]
            )
            for (idx, _item), count_map in zip(standings_items, standings_counts):
                counts_by_idx[idx].update(count_map)

        return counts_by_idx

    def persist_standings_snapshots(
        self, items: Sequence[TypedSourcePartitionPersistItem]
    ) -> list[Dict[str, int]]:
        """Persist a cohort of standings snapshots in batched Iceberg commits."""

        materialized = tuple(items)
        if not materialized:
            return []
        table = SEASON_DATASET_TABLES["standings"]
        if len(materialized) == 1 or not callable(
            getattr(self.pyiceberg_writer, "load_table", None)
        ):
            return [
                self.persist_table_snapshot(
                    item.result,
                    source_target_id=str(item.source_target_id or ""),
                    season_id=item.context.source_season_id,
                    context=item.context,
                    run_id=item.run_id,
                )
                for item in materialized
            ]

        seen_keys: set[tuple[str, str, str]] = set()
        for item in materialized:
            if not item.source_target_id:
                raise TypedBronzePersistenceError(
                    "Standings require their stable source target ID"
                )
            key = (
                item.source_target_id,
                str(item.context.source_competition_id),
                str(item.context.source_season_id),
            )
            if key in seen_keys:
                return [
                    self.persist_table_snapshot(
                        it.result,
                        source_target_id=str(it.source_target_id or ""),
                        season_id=it.context.source_season_id,
                        context=it.context,
                        run_id=it.run_id,
                    )
                    for it in materialized
                ]
            seen_keys.add(key)

        counts_by_idx: dict[int, Dict[str, int]] = {}
        prepared_writes: list[
            tuple[int, TypedSourcePartitionPersistItem, pd.DataFrame]
        ] = []
        clear_items: list[tuple[int, TypedSourcePartitionPersistItem]] = []
        ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)

        for idx, item in enumerate(materialized):
            action = _persistence_action(item.result)
            if action == "skip":
                counts_by_idx[idx] = {}
                continue
            if action == "clear":
                clear_items.append((idx, item))
                continue
            frame = self._prepare_table_snapshot_frame(
                item.result,
                source_target_id=str(item.source_target_id),
                season_id=item.context.source_season_id,
                context=item.context,
                run_id=item.run_id,
                ingested_at=ingested_at,
            )
            self._ensure_table(table, frame, schema=FBREF_STANDINGS_SCHEMA)
            prepared_writes.append((idx, item, frame))

        all_entries = [
            *[(idx, item) for idx, item, _frame in prepared_writes],
            *clear_items,
        ]
        if not all_entries:
            return [counts_by_idx[idx] for idx in range(len(materialized))]

        if not prepared_writes:
            if table in self._absent_tables:
                for idx, _item in clear_items:
                    counts_by_idx[idx] = {"standings": 0}
                return [counts_by_idx[idx] for idx in range(len(materialized))]
            if table not in self._known_tables:
                exists, arrow_schema = pyiceberg_table_exists(
                    self.pyiceberg_writer, self.schema, table
                )
                if not exists or arrow_schema is None:
                    self._absent_tables.add(table)
                    for idx, _item in clear_items:
                        counts_by_idx[idx] = {"standings": 0}
                    return [counts_by_idx[idx] for idx in range(len(materialized))]
                self._table_schemas[table] = arrow_schema
                self._table_columns[table] = self._schema_to_columns_map(arrow_schema)
                self._known_tables.add(table)
                self._absent_tables.discard(table)

        self._require_textual_scope_columns(
            table,
            self._cached_table_columns(table),
            ("source_target_id", "source_competition_id", "source_season_id"),
        )
        target_schema = self._cached_table_schema(table)

        grouped: dict[
            tuple[tuple[str, Any], ...],
            list[TypedSourcePartitionPersistItem],
        ] = {}
        for _idx, item in all_entries:
            part_scope = self._table_snapshot_partition_scope(
                table,
                season_id=item.context.source_season_id,
                context=item.context,
            )
            grouped.setdefault(tuple(sorted(part_scope.items())), []).append(item)

        existing_keys: set[tuple[str, str, str]] = set()
        for part_items, group_items in grouped.items():
            in_filters: Dict[str, Sequence[Any]] = {
                col: [val] for col, val in part_items
            }
            in_filters["source_target_id"] = list(
                dict.fromkeys(str(it.source_target_id) for it in group_items)
            )
            in_filters["source_competition_id"] = list(
                dict.fromkeys(
                    str(it.context.source_competition_id) for it in group_items
                )
            )
            in_filters["source_season_id"] = list(
                dict.fromkeys(
                    str(it.context.source_season_id) for it in group_items
                )
            )
            existing_tuples = scan_existing_tuples_for_in_filter(
                self.pyiceberg_writer,
                self.schema,
                table,
                in_filters=in_filters,
                select_columns=(
                    "source_target_id",
                    "source_competition_id",
                    "source_season_id",
                ),
            )
            existing_keys.update(
                (str(t[0]), str(t[1]), str(t[2])) for t in existing_tuples
            )

        new_rows: list[dict[str, Any]] = []
        replace_by_partition: dict[
            tuple[tuple[str, Any], ...],
            list[tuple[Mapping[str, Any], list[dict[str, Any]]]],
        ] = {}
        batch_id = str(all_entries[-1][1].run_id)

        for idx, item, frame in prepared_writes:
            rows = dataframe_to_normalized_rows(frame, target_schema)
            _validate_rows_against_arrow_schema(rows, target_schema)
            counts_by_idx[idx] = {"standings": len(rows)}
            key = (
                str(item.source_target_id),
                str(item.context.source_competition_id),
                str(item.context.source_season_id),
            )
            if key in existing_keys:
                part_scope = self._table_snapshot_partition_scope(
                    table,
                    season_id=item.context.source_season_id,
                    context=item.context,
                )
                scope = {
                    **part_scope,
                    "source_target_id": key[0],
                    "source_competition_id": key[1],
                    "source_season_id": key[2],
                }
                replace_by_partition.setdefault(
                    tuple(sorted(part_scope.items())), []
                ).append((scope, rows))
            else:
                new_rows.extend(rows)

        for idx, item in clear_items:
            counts_by_idx[idx] = {"standings": 0}
            key = (
                str(item.source_target_id),
                str(item.context.source_competition_id),
                str(item.context.source_season_id),
            )
            if key in existing_keys:
                part_scope = self._table_snapshot_partition_scope(
                    table,
                    season_id=item.context.source_season_id,
                    context=item.context,
                )
                scope = {
                    **part_scope,
                    "source_target_id": key[0],
                    "source_competition_id": key[1],
                    "source_season_id": key[2],
                }
                replace_by_partition.setdefault(
                    tuple(sorted(part_scope.items())), []
                ).append((scope, []))

        if new_rows:
            append_spec = WriteSpec(
                database=self.schema,
                table=table,
                mode="append",
                natural_key=(),
                scope_filter={},
                source="fbref",
                batch_id=batch_id,
            )
            append_res: WriteResult = call_pyiceberg_io(
                f"append {self.schema}.{table}",
                lambda: self.pyiceberg_writer.commit_batch(new_rows, append_spec),
            )
            if (
                not append_res.skipped_idempotent
                and append_res.rows_written != len(new_rows)
            ):
                raise TypedBronzePersistenceError(
                    f"Incomplete write for {table}: "
                    f"{append_res.rows_written} of {len(new_rows)}"
                )

        for replace_items in replace_by_partition.values():
            self._commit_batched_replace_scopes(
                table=table,
                scope_items=replace_items,
                batch_id=batch_id,
            )

        return [counts_by_idx[idx] for idx in range(len(materialized))]

    def persist_season_stats(
        self,
        parsed: Mapping[str, DatasetParseResult],
        *,
        context: TypedSourceContext,
        run_id: str,
        target_identity: str,
        source_target_id: Optional[str] = None,
    ) -> Dict[str, int]:
        del target_identity
        parser_errors = [
            name
            for name, result in parsed.items()
            if str(getattr(result.status, "value", result.status)).casefold()
            == DatasetStatus.ERROR.value
        ]
        if parser_errors:
            raise TypedBronzePersistenceError(
                f"Refusing season persistence; parser errors: {parser_errors}"
            )
        if "standings" in parsed and not source_target_id:
            raise TypedBronzePersistenceError(
                "Standings require their stable source target ID"
            )
        actions: Dict[str, str] = {}
        for dataset, result in parsed.items():
            action = _persistence_action(result)
            if action == "skip":
                continue
            if dataset not in SEASON_DATASET_TABLES:
                raise TypedBronzePersistenceError(
                    f"No typed Bronze table mapping for {dataset}"
                )
            actions[dataset] = action

        ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)
        counts: Dict[str, int] = {}
        for dataset, result in parsed.items():
            action = actions.get(dataset)
            if action is None:
                continue
            if dataset == "standings":
                assert source_target_id is not None
                counts.update(
                    self.persist_table_snapshot(
                        result,
                        source_target_id=source_target_id,
                        season_id=context.source_season_id,
                        context=context,
                        run_id=run_id,
                    )
                )
                continue
            table = SEASON_DATASET_TABLES[dataset]
            if action == "clear":
                counts[dataset] = self._persist_source_partition_empty(
                    table=table,
                    context=context,
                    run_id=run_id,
                )
            else:
                assert result.frame is not None
                counts[dataset] = self._persist_source_partition_frame(
                    dataset=dataset,
                    table=table,
                    frame=result.frame,
                    context=context,
                    run_id=run_id,
                    ingested_at=ingested_at,
                )
        return counts


class FBrefTypedBronzeAdapter:
    """Convenience facade for parse-from-raw then typed Bronze persistence."""

    def __init__(
        self, writer: Optional[FBrefTypedBronzeWriter] = None
    ) -> None:
        self.writer = writer or FBrefTypedBronzeWriter()

    def ingest_schedule_html(
        self,
        html: str | bytes,
        *,
        context: TypedSourceContext,
        run_id: str,
        target_identity: str,
    ) -> tuple[DatasetParseResult, Dict[str, int]]:
        parsed = parse_schedule_html(html, context=context)
        counts = self.writer.persist_schedule(
            parsed,
            context=context,
            run_id=run_id,
            target_identity=target_identity,
        )
        return parsed, counts

    def ingest_match_html(
        self,
        html: str | bytes,
        *,
        match_id: str,
        context: TypedSourceContext,
        run_id: str,
        target_identity: str,
        enabled_datasets: Optional[set[str]] = None,
        require_player_contract: bool = True,
        source_observed_at: Optional[datetime] = None,
    ) -> tuple[MatchParseResult, Dict[str, int]]:
        if source_observed_at is not None and source_observed_at.utcoffset() is None:
            raise ValueError("source_observed_at requires an explicit timezone")
        parsed = parse_match_html(
            html,
            match_id=match_id,
            context=context,
            enabled_datasets=enabled_datasets,
            require_player_contract=require_player_contract,
        )
        parsed.source_observed_at = source_observed_at
        counts = self.writer.persist_match(
            parsed,
            match_id=match_id,
            context=context,
            run_id=run_id,
            target_identity=target_identity,
        )
        return parsed, counts

    def ingest_season_stats_html(
        self,
        html: str | bytes,
        *,
        context: TypedSourceContext,
        stat_route: str,
        run_id: str,
        target_identity: str,
    ) -> tuple[Dict[str, DatasetParseResult], Dict[str, int]]:
        parsed = parse_season_stats_html(
            html, context=context, stat_route=stat_route
        )
        counts = self.writer.persist_season_stats(
            parsed,
            context=context,
            run_id=run_id,
            target_identity=target_identity,
        )
        return parsed, counts


__all__ = [
    "CANONICAL_TYPED_BRONZE_SCHEMAS",
    "COMPATIBILITY_LEAGUE_BY_COMPETITION_ID",
    "FBrefTypedBronzeAdapter",
    "FBrefTypedBronzeWriter",
    "MATCH_AVAILABILITY_TABLE",
    "MATCH_COMPLETION_DATASET",
    "MATCH_DATASET_TABLES",
    "SEASON_DATASET_TABLES",
    "SEASON_ROUTE_DATASETS",
    "SQUAD_ROSTER_TABLE",
    "TYPED_BRONZE_PARSER_VERSION",
    "TypedBronzeBatchUnsupported",
    "TypedBronzeError",
    "TypedBronzePersistenceError",
    "TypedMatchPersistItem",
    "TypedSourcePartitionPersistItem",
    "TypedSquadRosterPersistItem",
    "TypedSourceContext",
    "compatibility_league_alias",
    "parse_match_html",
    "parse_schedule_html",
    "parse_season_stats_html",
    "typed_result_requires_persistence",
]
