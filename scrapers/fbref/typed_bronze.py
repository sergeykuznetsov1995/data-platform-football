"""Offline compatibility parsing and idempotent typed Bronze persistence.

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

import hashlib
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from types import MappingProxyType
from typing import Dict, Mapping, Optional, Protocol, Sequence

import pandas as pd
import pyarrow as pa
from bs4 import BeautifulSoup

from scrapers.base.sql_validator import validate_catalog_qualified_name
from scrapers.fbref.constants import LEAGUE_IDS
from scrapers.fbref.discovery import has_valid_zero_table_season_signature
from scrapers.fbref.html_parser import (
    extract_tables_from_comments,
    find_player_stats_table,
    find_schedule_table,
    find_team_stats_table,
    team_stats_table_ids,
)
from scrapers.fbref.parsers.table_parser import _comment_table_values
from scrapers.fbref.match_parser import (
    DatasetParseResult,
    DatasetStatus,
    MatchPageParseError,
    MatchParseResult,
    parse_match_html as parse_existing_match_html,
)
from scrapers.fbref.page_document import response_owns_target_page
from scrapers.fbref.season_tables import standings_result
from scrapers.schemas.fbref import FBREF_SQUAD_ROSTER_SCHEMA, FBREF_STANDINGS_SCHEMA


# v8 (#1330/#1331): page-scoped standings/rosters, scorebox and formation,
# and availability dates from the original fetch. Old receipts stay versioned.
# v7 (#1331): all tables from a shared HTML comment reach the typed datasets.
# v4 (#949): paired with PAGE_DOCUMENT_VERSION v4.  c75879b started propagating
# the dataset absence reason into manifest.error_message without bumping the
# version, so reason-less v3 typed manifests (restricted shot_events, empty
# match_player_stats, not_applicable player_stats) block acceptance evidence
# classification and cannot be overwritten.  A fresh version re-materialises them.
from scrapers.fbref.policy import (
    EMPTY_MATCH_DATA_REVIEW_INTERVAL,
    MATCH_DATASET_NAMES,
    RESTRICTED_DATA_REVIEW_INTERVAL,
    TYPED_BRONZE_PARSER_VERSION,
)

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


class _TrinoManager(Protocol):
    """Small persistence surface used by :class:`FBrefTypedBronzeWriter`."""

    catalog: str

    def insert_dataframe(self, schema: str, table: str, df: pd.DataFrame, *, column_types: Mapping[str, str]) -> int: ...

    def execute_query(self, sql: str) -> list: ...

    def _execute_replacement(self, sql: str) -> None: ...

    def drop_table(self, schema: str, table: str, if_exists: bool = True) -> None: ...

    def table_exists(self, schema: str, table: str) -> bool: ...

    def arrow_schema_to_trino(self, arrow_schema: pa.Schema) -> Dict[str, str]: ...

    def create_iceberg_table(
        self,
        schema: str,
        table: str,
        columns: Dict[str, str],
        partition_columns: Optional[Sequence[str]] = None,
    ) -> None: ...

    def get_table_columns(self, schema: str, table: str) -> Dict[str, str]: ...

    def add_column(
        self, schema: str, table: str, column: str, column_type: str
    ) -> None: ...

    def insert_dataframe_atomic(
        self,
        schema: str,
        table: str,
        df: pd.DataFrame,
        batch_size: int = 1000,
        delete_filter: Optional[str] = None,
        staging_id: Optional[str] = None,
        single_statement_replace: bool = False,
        target_column_types: Optional[Mapping[str, str]] = None,
    ) -> int: ...

    def validate_dataframe_values(
        self,
        df: pd.DataFrame,
        column_types: Mapping[str, str],
    ) -> None: ...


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
class _ValidatedMatchPersistItem:
    item: TypedMatchPersistItem
    actions: Mapping[str, str]
    availability_rows: tuple[dict[str, object], ...]


@dataclass(frozen=True)
class _PreparedTypedTableWrite:
    dataset: str
    table: str
    decorated: Optional[pd.DataFrame]
    delete_filter: str
    staging_parts: tuple[object, ...]


@dataclass(frozen=True)
class _PreparedMatchBatch:
    table_writes: tuple[_PreparedTypedTableWrite, ...]
    availability: pd.DataFrame
    availability_filter: str
    availability_staging_parts: tuple[object, ...]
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
        # Same identity the parser uses (finders.team_stats_table_ids): a
        # substring probe here would call the opponent's ``*_against`` table
        # or another route such as ``passing_types`` "the source table for
        # this dataset".  Since the parser can no longer read those, the page
        # would be reported as SeasonPageSchemaDriftError and
        # pipeline._parse_typed would abort the whole page instead of marking
        # one dataset as not published.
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
                [*soup.find_all("table"), *_comment_table_values(comment_tables)], soup=soup,
                canonical_url=canonical_url, competition_id=context.source_competition_id,
                season_id=context.source_season_id,
            )
        has_any_table = soup.find("table") is not None or bool(comment_tables)
        # Two proofs, one verdict: the season signature (heading/canonical plus
        # a competition-history backlink) and the target's own canonical
        # address.  The generic gate in ``page_document`` accepts a tableless
        # season-stats page on the second one, so accepting it here too keeps a
        # page that cleared generic from dying on TypedBronzeError.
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


def _sql_string(value: object) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _source_partition_filter(context: TypedSourceContext) -> str:
    native = (
        f"source_competition_id = {_sql_string(context.source_competition_id)} "
        f"AND source_season_id = {_sql_string(context.source_season_id)}"
    )
    if context.season is None:
        return native
    legacy = (
        "source_competition_id IS NULL AND source_season_id IS NULL "
        f"AND league = {_sql_string(context.league)} "
        f"AND season = {int(context.season)}"
    )
    return f"(({native}) OR ({legacy}))"


def _staging_identity(*parts: object) -> str:
    seed = "\x1f".join(str(part) for part in parts)
    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:16]
    # UUID suffix prevents concurrent retries/shards from sharing a stage.
    return f"fbref_{digest}_{uuid.uuid4().hex[:12]}"


class FBrefTypedBronzeWriter:
    """Write existing typed tables with source-aware replace semantics."""

    def __init__(
        self,
        manager: Optional[_TrinoManager] = None,
        *,
        schema: str = "bronze",
    ) -> None:
        if manager is None:
            from scrapers.base.trino_manager import TrinoTableManager

            manager = TrinoTableManager()
        self.manager = manager
        self.schema = schema
        # A writer lives for one bounded raw-first runner process.  Cache only
        # affirmative target metadata: another observation may introduce an
        # additive parser column, while a transient failed existence probe must
        # never become a cached "table is absent" decision.
        self._known_tables: set[str] = set()
        self._table_columns: Dict[str, Dict[str, str]] = {}

    @staticmethod
    def _normalized_columns(
        columns: Mapping[str, str],
    ) -> Dict[str, str]:
        return {
            str(name).casefold(): str(column_type)
            for name, column_type in columns.items()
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

    def _cached_table_columns(self, table: str) -> Dict[str, str]:
        cached = self._table_columns.get(table)
        if cached is not None:
            return cached
        columns = self._normalized_columns(
            self.manager.get_table_columns(self.schema, table)
        )
        # Publish the cache only after DESCRIBE completed successfully.
        self._table_columns[table] = columns
        self._known_tables.add(table)
        return columns

    def _ensure_table(
        self, table: str, frame: pd.DataFrame, *, schema: Optional[pa.Schema] = None,
    ) -> Dict[str, str]:
        arrow_schema = pa.Table.from_pandas(
            frame, schema=schema, preserve_index=False
        ).schema
        columns = self.manager.arrow_schema_to_trino(arrow_schema)
        if table not in self._known_tables and not self.manager.table_exists(
            self.schema, table
        ):
            partitions = [
                column
                for column in ("league", "season")
                if column in columns
            ]
            self.manager.create_iceberg_table(
                self.schema,
                table,
                columns,
                partition_columns=partitions or None,
            )
            # ``table_exists`` is intentionally fail-closed and can return
            # False after a transient Trino error.  CREATE IF NOT EXISTS may
            # therefore be a no-op for an existing table: always DESCRIBE the
            # installed schema instead of trusting parser-inferred types.
        existing = self._cached_table_columns(table)
        for name, column_type in columns.items():
            if name.casefold() not in existing:
                self.manager.add_column(
                    self.schema, table, name, column_type
                )
                # Additive schema evolution is visible to every later frame in
                # this writer.  Update only after ALTER succeeds so a retry
                # still attempts the missing column after any failure.
                existing[name.casefold()] = column_type
        return dict(existing)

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

    def _persist_frame(
        self,
        *,
        dataset: str,
        table: str,
        frame: pd.DataFrame,
        context: TypedSourceContext,
        run_id: str,
        target_identity: str,
        delete_filter: str,
        ingested_at: datetime,
    ) -> int:
        decorated = self._decorate(
            frame,
            dataset=dataset,
            context=context,
            run_id=run_id,
            ingested_at=ingested_at,
        )
        return self._persist_decorated_frame(
            dataset=dataset,
            table=table,
            decorated=decorated,
            delete_filter=delete_filter,
            staging_parts=(run_id, target_identity, dataset, table),
        )

    def _persist_decorated_frame(
        self,
        *,
        dataset: str,
        table: str,
        decorated: pd.DataFrame,
        delete_filter: str,
        staging_parts: Sequence[object],
        target_column_types: Optional[Mapping[str, str]] = None,
    ) -> int:
        """Replace an exact scope with an already-decorated frame."""

        resolved_column_types = (
            dict(target_column_types)
            if target_column_types is not None
            else self._ensure_table(table, decorated)
        )
        staging_id = _staging_identity(*staging_parts)
        inserted = self.manager.insert_dataframe_atomic(
            self.schema,
            table,
            decorated,
            delete_filter=delete_filter,
            staging_id=staging_id,
            single_statement_replace=True,
            target_column_types=resolved_column_types,
        )
        if inserted != len(decorated):
            raise TypedBronzePersistenceError(
                f"Row count mismatch for {table}: "
                f"inserted={inserted}, expected={len(decorated)}"
            )
        return inserted

    def _persist_empty(
        self,
        *,
        table: str,
        delete_filter: str,
        source_partition: bool = False,
    ) -> int:
        # A never-created typed table is already the desired empty state. Do
        # not invent a schema from a zero-row frame merely to record success.
        if table not in self._known_tables:
            if not self.manager.table_exists(self.schema, table):
                return 0
            self._known_tables.add(table)
        if source_partition:
            # Legacy typed tables predate source-native identity. The empty
            # replacement filter uses these columns, so migrate them before
            # issuing its DELETE just as the non-empty path does in
            # ``_ensure_table``.
            existing = self._cached_table_columns(table)
            for column in (
                "source_competition_id",
                "source_season_id",
            ):
                if column.casefold() not in existing:
                    self.manager.add_column(
                        self.schema, table, column, "VARCHAR"
                    )
                    existing[column.casefold()] = "VARCHAR"
        deleted = self.manager.insert_dataframe_atomic(
            self.schema,
            table,
            pd.DataFrame(),
            delete_filter=delete_filter,
            single_statement_replace=True,
        )
        if deleted != 0:
            raise TypedBronzePersistenceError(
                f"Empty replacement for {table} returned {deleted} rows"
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
        action = _persistence_action(parsed)
        if action == "skip":
            return {}
        delete_filter = _source_partition_filter(context)
        if action == "clear":
            return {
                "schedule": self._persist_empty(
                    table="fbref_schedule",
                    delete_filter=delete_filter,
                    source_partition=True,
                )
            }
        assert parsed.frame is not None
        ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)
        count = self._persist_frame(
            dataset="schedule",
            table="fbref_schedule",
            frame=parsed.frame,
            context=context,
            run_id=run_id,
            target_identity=target_identity,
            delete_filter=delete_filter,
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
        """Materialize every frame and local schema before any manager call."""

        ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)
        counts: list[Dict[str, int]] = [{} for _item in items]
        table_writes: list[_PreparedTypedTableWrite] = []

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

            delete_filter = " OR ".join(
                f"match_id = {_sql_string(validated.item.match_id)}"
                for _index, validated in affected
            )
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
                    delete_filter=delete_filter,
                    staging_parts=(
                        "batch",
                        *(
                            validated.item.target_identity
                            for _, validated in affected
                        ),
                        dataset,
                        table,
                    ),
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
        observed = pd.to_datetime(availability["source_observed_at"], utc=True).dt.tz_convert(None)
        availability["source_observed_at"] = observed
        zero_rows = availability["availability"].isin(_CLEAR_TO_EMPTY_STATUSES)
        review = (observed + EMPTY_MATCH_DATA_REVIEW_INTERVAL).where(zero_rows)
        restricted = zero_rows & (
            availability["dataset"].eq("shot_events")
            | availability["availability"].eq(DatasetStatus.RESTRICTED.value)
        )
        availability["review_after"] = review.mask(restricted, observed + RESTRICTED_DATA_REVIEW_INTERVAL)
        pa.Table.from_pandas(availability, preserve_index=False)
        availability_filter = " OR ".join(
            "match_id = "
            f"{_sql_string(row['match_id'])} AND dataset = "
            f"{_sql_string(row['dataset'])}"
            for validated in items
            for row in validated.availability_rows
        )
        return _PreparedMatchBatch(
            table_writes=tuple(table_writes),
            availability=availability,
            availability_filter=availability_filter,
            availability_staging_parts=(
                "batch",
                *(validated.item.target_identity for validated in items),
                "dataset_availability",
                MATCH_AVAILABILITY_TABLE,
            ),
            counts=tuple(dict(item_counts) for item_counts in counts),
        )

    def _persist_validated_match_batch(
        self, items: Sequence[_ValidatedMatchPersistItem]
    ) -> list[Dict[str, int]]:
        prepared = self._prepare_validated_match_batch(items)

        # Complete every metadata/schema preflight before the first live row
        # commit. DDL may be needed for a fresh table, but a later DESCRIBE or
        # ALTER failure cannot follow an earlier dataset replacement.
        target_column_types: Dict[str, Dict[str, str]] = {}
        absent_clear_tables: set[str] = set()
        for write in prepared.table_writes:
            if write.decorated is not None:
                target_column_types[write.table] = self._ensure_table(
                    write.table, write.decorated
                )
                continue
            if write.table not in self._known_tables:
                if self.manager.table_exists(self.schema, write.table):
                    self._known_tables.add(write.table)
                else:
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

        # Exercise the exact production scalar formatter for the complete
        # cohort after schemas are authoritative and before any live write.
        for write in prepared.table_writes:
            if write.decorated is not None:
                self.manager.validate_dataframe_values(
                    write.decorated, target_column_types[write.table]
                )
        self.manager.validate_dataframe_values(
            prepared.availability,
            target_column_types[MATCH_AVAILABILITY_TABLE],
        )

        for write in prepared.table_writes:
            if write.decorated is None:
                if write.table in absent_clear_tables:
                    continue
                self._persist_empty(
                    table=write.table,
                    delete_filter=write.delete_filter,
                )
                continue
            self._persist_decorated_frame(
                dataset=write.dataset,
                table=write.table,
                decorated=write.decorated,
                delete_filter=write.delete_filter,
                staging_parts=write.staging_parts,
                target_column_types=target_column_types[write.table],
            )

        # Independent typed completion evidence remains the final Iceberg
        # write. Each tuple is spelled out to avoid Cartesian IN-set deletes.
        self._persist_decorated_frame(
            dataset="dataset_availability",
            table=MATCH_AVAILABILITY_TABLE,
            decorated=prepared.availability,
            delete_filter=prepared.availability_filter,
            staging_parts=prepared.availability_staging_parts,
            target_column_types=target_column_types[MATCH_AVAILABILITY_TABLE],
        )
        return [dict(item_counts) for item_counts in prepared.counts]

    def persist_matches(
        self, items: Sequence[TypedMatchPersistItem]
    ) -> list[Dict[str, int]]:
        """Persist a validated match cohort with one replacement per table."""

        materialized = tuple(items)
        if not materialized:
            return []
        validated = self._validate_match_batch(materialized)
        return self._persist_validated_match_batch(validated)

    def _execute_replacement(self, sql: str) -> None:
        execute_replacement = getattr(self.manager, "_execute_replacement", None)
        if callable(execute_replacement):
            execute_replacement(sql)
            return
        execute_committing = getattr(self.manager, "_execute_committing", None)
        if callable(execute_committing):
            execute_committing(sql)
            return
        self.manager.execute_query(sql)

    def persist_table_snapshot(
        self,
        result: DatasetParseResult,
        *,
        source_target_id: str,
        season_id: Optional[str],
        context: Optional[TypedSourceContext],
        run_id: str,
    ) -> Dict[str, int]:
        """Replace this source page's edition without comparing nullable data cells."""
        dataset = result.dataset
        tables = {
            "squad_roster": (SQUAD_ROSTER_TABLE, FBREF_SQUAD_ROSTER_SCHEMA),
            "standings": (SEASON_DATASET_TABLES["standings"], FBREF_STANDINGS_SCHEMA),
        }
        if dataset not in tables or not source_target_id:
            raise TypedBronzePersistenceError("Source table snapshot requires dataset and target identity")
        if dataset == "standings" and (context is None or context.source_season_id != season_id):
            raise TypedBronzePersistenceError("Standings require source competition and season")
        action = _persistence_action(result)
        if action == "skip":
            return {}
        table, schema = tables[dataset]
        scope = {"source_target_id": source_target_id, "source_season_id": season_id}
        if context is not None:
            scope["source_competition_id"] = context.source_competition_id

        def predicate(prefix):
            return " AND ".join(
                f"{prefix}{name} IS NULL" if value is None else f"{prefix}{name} = {_sql_string(value)}"
                for name, value in scope.items()
            )

        if action == "clear":
            return {dataset: self._persist_empty(table=table, delete_filter=predicate(""))}

        frame = result.frame
        assert frame is not None
        if context is None:
            native_seasons = frame["source_season_id"]
            same_edition = native_seasons.isna() if season_id is None else native_seasons.eq(season_id).fillna(False)
            if not same_edition.all():
                raise TypedBronzePersistenceError("Roster rows belong to a different edition")
            frame = frame.copy()
            frame["league"] = frame["source_competition_id"].map(
                lambda cid: compatibility_league_alias(str(cid)) if pd.notna(cid) else None
            ).astype("string")
            year = _legacy_season_year(season_id)
            frame["season"] = pd.Series(year, index=frame.index, dtype="Int64")
        frame = self._decorate(
            frame, dataset=dataset, context=context, run_id=run_id,
            ingested_at=datetime.now(timezone.utc).replace(tzinfo=None),
        )
        for name, value in scope.items():
            frame[name] = pd.Series(value, index=frame.index, dtype="string")
        target_types = self._ensure_table(table, frame, schema=schema)
        self._require_textual_scope_columns(table, target_types, tuple(scope))
        columns = {name: target_types[name.casefold()] for name in frame.columns}
        stage = f"{table}__stg_{_staging_identity(run_id, source_target_id, dataset)}"
        qualified = validate_catalog_qualified_name(self.manager.catalog, self.schema, table)
        qualified_stage = validate_catalog_qualified_name(self.manager.catalog, self.schema, stage)
        self.manager.create_iceberg_table(self.schema, stage, columns)
        try:
            inserted = self.manager.insert_dataframe(self.schema, stage, frame, column_types=columns)
            staged = self.manager.execute_query(f"SELECT count(*) FROM {qualified_stage}")[0][0]
            if staged != len(frame) or inserted != len(frame):
                raise TypedBronzePersistenceError(f"Incomplete stage for {table}: {staged} of {len(frame)}")
        except Exception:
            self.manager.drop_table(self.schema, stage, if_exists=True)
            raise

        # Exactly one source marker matches all old rows within this scope,
        # including rows from an ambiguous previous commit of this same MERGE.
        # The insert branch can therefore be replayed without duplicating rows.
        names = ", ".join(f'"{name}"' for name in columns)
        values = ", ".join(f's."{name}"' for name in columns)
        self._execute_replacement(
            f"MERGE INTO {qualified} t USING (SELECT false AS remove_scope, {names} FROM {qualified_stage} "
            f"UNION ALL SELECT true AS remove_scope, {names} FROM (SELECT * FROM {qualified_stage} LIMIT 1)) s "
            f"ON s.remove_scope AND t.source_target_id = s.source_target_id AND {predicate('t.')} "
            f"WHEN MATCHED THEN DELETE "
            f"WHEN NOT MATCHED AND NOT s.remove_scope THEN INSERT ({names}) VALUES ({values})"
        )
        # A failed final commit retains the validated stage, as for the existing writer.
        self.manager.drop_table(self.schema, stage, if_exists=True)
        return {dataset: len(frame)}

    def persist_season_stats(
        self,
        parsed: Mapping[str, DatasetParseResult],
        *,
        context: TypedSourceContext,
        run_id: str,
        target_identity: str,
        source_target_id: Optional[str] = None,
    ) -> Dict[str, int]:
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
            raise TypedBronzePersistenceError("Standings require their stable source target ID")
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
                counts.update(self.persist_table_snapshot(
                    result, source_target_id=source_target_id,
                    season_id=context.source_season_id, context=context, run_id=run_id,
                ))
                continue
            table = SEASON_DATASET_TABLES[dataset]
            delete_filter = _source_partition_filter(context)
            if action == "clear":
                counts[dataset] = self._persist_empty(
                    table=table,
                    delete_filter=delete_filter,
                    source_partition=True,
                )
            else:
                assert result.frame is not None
                counts[dataset] = self._persist_frame(
                    dataset=dataset,
                    table=table,
                    frame=result.frame,
                    context=context,
                    run_id=run_id,
                    target_identity=target_identity,
                    delete_filter=delete_filter,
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
    "COMPATIBILITY_LEAGUE_BY_COMPETITION_ID",
    "FBrefTypedBronzeAdapter",
    "FBrefTypedBronzeWriter",
    "MATCH_COMPLETION_DATASET",
    "MATCH_AVAILABILITY_TABLE",
    "MATCH_DATASET_TABLES",
    "SEASON_DATASET_TABLES",
    "SQUAD_ROSTER_TABLE",
    "SEASON_ROUTE_DATASETS",
    "TYPED_BRONZE_PARSER_VERSION",
    "TypedBronzeError",
    "TypedBronzeBatchUnsupported",
    "TypedBronzePersistenceError",
    "TypedMatchPersistItem",
    "TypedSourceContext",
    "compatibility_league_alias",
    "parse_match_html",
    "parse_schedule_html",
    "parse_season_stats_html",
]
