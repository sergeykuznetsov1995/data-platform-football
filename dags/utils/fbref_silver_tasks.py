"""Dedicated FBref Silver runner, build state, reconciliation & revision log (#2716, epic #2712).

Kept completely independent of the sealed ``dags/utils/silver_tasks.py`` (no
imports from ``utils.silver_tasks``) and free of top-level ``airflow`` or
``scrapers`` imports so standalone unit tests and offline checks run cleanly.

All Trino queries authenticate strictly as ``src_fbref`` using
``TRINO_SRC_FBREF_PASSWORD`` (fail-closed if missing, empty, or authenticated
as any other principal).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[2]

FBREF_TRINO_USER = "src_fbref"
FBREF_TRINO_PASSWORD_ENV = "TRINO_SRC_FBREF_PASSWORD"
FBREF_TRINO_SOURCE = "fbref:silver"

SILVER_CATALOG = "iceberg"
SILVER_SCHEMA = "silver"
OPS_SCHEMA = "ops"
BUILD_STATE_TABLE = "iceberg.ops.fbref_silver_build_state"
MATCH_SNAPSHOT_TABLE = "iceberg.ops.fbref_match_snapshot"
MATCH_REVISION_LOG_TABLE = "iceberg.ops.fbref_match_revision_log"
GLOBAL_PARTITION_KEY = "__global__"

GATE_TASK_ID = "check_fbref_bronze_ready"
XCOM_RUN_CONTEXT_KEY = "fbref_silver_run_context"

FBREF_CONFLICTING_DAG_IDS: Tuple[str, ...] = (
    "dag_ingest_fbref",
    "dag_fbref_history_controller",
    "dag_backfill_fbref",
    "dag_reparse_fbref",
    "dag_replay_fbref",
    "dag_replay_fbref_bronze",
    "dag_accept_fbref_bronze",
    "dag_iceberg_maintenance_daily",
)

MIN_COMPLETENESS_RATIO = 0.95
DEFAULT_MAX_SCOPE_AGE_HOURS = 48
MIN_TRY_CAST_SAMPLE = 20

# Bounded session properties for the ``sources.src_fbref`` Trino resource group
# (40% soft memory limit on the 6GB coordinator query budget -> 2GB query cap).
FBREF_TRINO_SESSION_PROPERTIES: Dict[str, str] = {
    "enable_dynamic_filtering": "false",
    "query_max_memory": "2GB",
    "query_max_total_memory": "2GB",
    "query_max_run_time": "30m",
    "task_concurrency": "4",
    "task_max_writer_count": "4",
    "scale_writers": "false",
    "min_hash_partition_count_for_write": "4",
    "redistribute_writes": "false",
}

_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_SEASON_SLUG_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_RAW_SEASON_RANGE_RE = re.compile(r"^\d{4}[-–]\d{4}$")
_DANGEROUS_KEYWORDS = frozenset(
    {
        "DROP",
        "DELETE",
        "INSERT",
        "UPDATE",
        "ALTER",
        "CREATE",
        "TRUNCATE",
        "EXEC",
        "EXECUTE",
        "GRANT",
        "REVOKE",
        "UNION",
        "INTO",
    }
)


@dataclass(frozen=True)
class TryCastCheck:
    """Audit rule comparing a ``*_raw`` column against its ``TRY_CAST`` twin."""

    raw_col: str
    typed_col: str
    max_failure_rate: float


@dataclass(frozen=True)
class FBrefSilverTable:
    """Declarative specification for one Charter §8 FBref Silver table."""

    task_id: str
    sql_file: str
    table_name: str
    scope: str
    partitioning: Tuple[str, ...]
    natural_key: Tuple[str, ...]
    bronze_sources: Tuple[str, ...]
    watermark_sources: Tuple[str, ...]
    try_cast_checks: Tuple[TryCastCheck, ...] = ()
    is_anchor: bool = False


_MATCH_SPINE_TABLES: Tuple[str, ...] = (
    "fbref_match_team_stats",
    "fbref_match_meta",
    "fbref_dataset_availability",
)
_ROSTER_ELIGIBLE_TABLES: Tuple[str, ...] = (
    "fbref_squad_roster",
    "fbref_standings",
    "fbref_team_stats",
    "fbref_match_meta",
)
_NATION_AGE_TRY_CHECKS: Tuple[TryCastCheck, ...] = (
    TryCastCheck("nation_raw", "nation_code", 0.01),
    TryCastCheck("age_raw", "age_years", 0.01),
)
_MATCH_SCORE_TRY_CHECKS: Tuple[TryCastCheck, ...] = (
    TryCastCheck("wk_raw", "gameweek", 0.05),
    TryCastCheck("score_raw", "home_goals", 0.05),
    TryCastCheck("score_raw", "away_goals", 0.05),
    TryCastCheck("attendance_raw", "attendance", 0.05),
)


def _unique_tuple(*seqs: Sequence[str]) -> Tuple[str, ...]:
    seen: List[str] = []
    for seq in seqs:
        for item in seq:
            if item not in seen:
                seen.append(item)
    return tuple(seen)


# Ordered specification of all 19 FBref Silver core tables
# (configs/medallion/fbref_silver/core_schema.yaml).
FBREF_SILVER_TABLES: Tuple[FBrefSilverTable, ...] = (
    FBrefSilverTable(
        task_id="competition_seasons",
        sql_file="dags/sql/silver/fbref_competition_seasons.sql.j2",
        table_name="fbref_competition_seasons",
        scope="global",
        partitioning=(),
        natural_key=("source_competition_id", "source_season_id"),
        bronze_sources=("fbref_target_scope",),
        watermark_sources=("fbref_target_scope",),
        is_anchor=True,
    ),
    FBrefSilverTable(
        task_id="matches",
        sql_file="dags/sql/silver/fbref_matches.sql.j2",
        table_name="fbref_matches",
        scope="context",
        partitioning=("season",),
        natural_key=("source_competition_id", "source_season_id", "match_id"),
        bronze_sources=(
            "fbref_match_team_stats",
            "fbref_match_meta",
            "fbref_dataset_availability",
            "fbref_match_officials",
            "fbref_schedule",
        ),
        watermark_sources=_unique_tuple(
            _MATCH_SPINE_TABLES,
            ("fbref_match_officials", "fbref_schedule"),
        ),
        try_cast_checks=_MATCH_SCORE_TRY_CHECKS,
        is_anchor=True,
    ),
    FBrefSilverTable(
        task_id="match_teams",
        sql_file="dags/sql/silver/fbref_match_teams.sql.j2",
        table_name="fbref_match_teams",
        scope="context",
        partitioning=("season",),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "match_id",
            "team_side",
        ),
        bronze_sources=(
            "fbref_match_team_stats",
            "fbref_match_meta",
            "fbref_match_managers",
            "fbref_lineups",
        ),
        watermark_sources=_unique_tuple(
            _MATCH_SPINE_TABLES,
            ("fbref_match_managers", "fbref_lineups"),
        ),
        is_anchor=True,
    ),
    FBrefSilverTable(
        task_id="match_lineups",
        sql_file="dags/sql/silver/fbref_match_lineups.sql.j2",
        table_name="fbref_match_lineups",
        scope="context",
        partitioning=("season",),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "match_id",
            "team",
            "player_key",
        ),
        bronze_sources=("fbref_lineups",),
        watermark_sources=_unique_tuple(("fbref_lineups",), _MATCH_SPINE_TABLES),
        try_cast_checks=(TryCastCheck("shirt_number_raw", "shirt_number", 0.01),),
    ),
    FBrefSilverTable(
        task_id="match_player_stats",
        sql_file="dags/sql/silver/fbref_match_player_stats.sql.j2",
        table_name="fbref_match_player_stats",
        scope="context",
        partitioning=("season",),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "match_id",
            "team_side",
            "player_key",
        ),
        bronze_sources=("fbref_match_player_stats",),
        watermark_sources=_unique_tuple(
            ("fbref_match_player_stats",), _MATCH_SPINE_TABLES
        ),
        try_cast_checks=_NATION_AGE_TRY_CHECKS,
    ),
    FBrefSilverTable(
        task_id="match_keeper_stats",
        sql_file="dags/sql/silver/fbref_match_keeper_stats.sql.j2",
        table_name="fbref_match_keeper_stats",
        scope="context",
        partitioning=("season",),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "match_id",
            "team_side",
            "player_key",
        ),
        bronze_sources=("fbref_match_keeper_stats",),
        watermark_sources=_unique_tuple(
            ("fbref_match_keeper_stats",), _MATCH_SPINE_TABLES
        ),
        try_cast_checks=_NATION_AGE_TRY_CHECKS,
    ),
    FBrefSilverTable(
        task_id="match_events",
        sql_file="dags/sql/silver/fbref_match_events.sql.j2",
        table_name="fbref_match_events",
        scope="context",
        partitioning=("season",),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "match_id",
            "event_ordinal",
        ),
        bronze_sources=("fbref_match_events",),
        watermark_sources=_unique_tuple(("fbref_match_events",), _MATCH_SPINE_TABLES),
        try_cast_checks=(TryCastCheck("minute_raw", "minute", 0.01),),
    ),
    FBrefSilverTable(
        task_id="schedule",
        sql_file="dags/sql/silver/fbref_schedule.sql.j2",
        table_name="fbref_schedule",
        scope="context",
        partitioning=("season",),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "schedule_row_key",
        ),
        bronze_sources=("fbref_schedule",),
        watermark_sources=("fbref_schedule",),
        try_cast_checks=_MATCH_SCORE_TRY_CHECKS,
        is_anchor=True,
    ),
    FBrefSilverTable(
        task_id="standings",
        sql_file="dags/sql/silver/fbref_standings.sql.j2",
        table_name="fbref_standings",
        scope="context",
        partitioning=(),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "source_table_id",
            "table_caption_key",
            "team_key",
        ),
        bronze_sources=("fbref_standings",),
        watermark_sources=("fbref_standings",),
    ),
    FBrefSilverTable(
        task_id="squad_rosters",
        sql_file="dags/sql/silver/fbref_squad_rosters.sql.j2",
        table_name="fbref_squad_rosters",
        scope="global",
        partitioning=(),
        natural_key=(
            "squad_id",
            "source_season_id",
            "competition_scope",
            "source_table_id",
            "player_key",
        ),
        bronze_sources=("fbref_squad_roster",),
        watermark_sources=_ROSTER_ELIGIBLE_TABLES,
        try_cast_checks=_NATION_AGE_TRY_CHECKS
        + (TryCastCheck("shirt_number_raw", "shirt_number", 0.01),),
    ),
    FBrefSilverTable(
        task_id="player_season_stats",
        sql_file="dags/sql/silver/fbref_player_season_stats.sql.j2",
        table_name="fbref_player_season_stats",
        scope="context",
        partitioning=(),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "player_key",
            "squad",
        ),
        bronze_sources=("fbref_player_stats",),
        watermark_sources=("fbref_player_stats",),
        try_cast_checks=_NATION_AGE_TRY_CHECKS,
    ),
    FBrefSilverTable(
        task_id="player_season_shooting",
        sql_file="dags/sql/silver/fbref_player_season_shooting.sql.j2",
        table_name="fbref_player_season_shooting",
        scope="context",
        partitioning=(),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "player_key",
            "squad",
        ),
        bronze_sources=("fbref_player_shooting",),
        watermark_sources=("fbref_player_shooting",),
        try_cast_checks=_NATION_AGE_TRY_CHECKS,
    ),
    FBrefSilverTable(
        task_id="player_season_misc",
        sql_file="dags/sql/silver/fbref_player_season_misc.sql.j2",
        table_name="fbref_player_season_misc",
        scope="context",
        partitioning=(),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "player_key",
            "squad",
        ),
        bronze_sources=("fbref_player_misc",),
        watermark_sources=("fbref_player_misc",),
        try_cast_checks=_NATION_AGE_TRY_CHECKS,
    ),
    FBrefSilverTable(
        task_id="player_season_playing_time",
        sql_file="dags/sql/silver/fbref_player_season_playing_time.sql.j2",
        table_name="fbref_player_season_playing_time",
        scope="context",
        partitioning=(),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "player_key",
            "squad",
        ),
        bronze_sources=("fbref_player_playingtime",),
        watermark_sources=("fbref_player_playingtime",),
        try_cast_checks=_NATION_AGE_TRY_CHECKS,
    ),
    FBrefSilverTable(
        task_id="keeper_season_stats",
        sql_file="dags/sql/silver/fbref_keeper_season_stats.sql.j2",
        table_name="fbref_keeper_season_stats",
        scope="context",
        partitioning=(),
        natural_key=(
            "source_competition_id",
            "source_season_id",
            "player_key",
            "squad",
        ),
        bronze_sources=("fbref_keeper_keeper",),
        watermark_sources=("fbref_keeper_keeper",),
        try_cast_checks=_NATION_AGE_TRY_CHECKS,
    ),
    FBrefSilverTable(
        task_id="team_season_stats",
        sql_file="dags/sql/silver/fbref_team_season_stats.sql.j2",
        table_name="fbref_team_season_stats",
        scope="context",
        partitioning=(),
        natural_key=("source_competition_id", "source_season_id", "team_key"),
        bronze_sources=("fbref_team_stats",),
        watermark_sources=("fbref_team_stats",),
    ),
    FBrefSilverTable(
        task_id="team_season_shooting",
        sql_file="dags/sql/silver/fbref_team_season_shooting.sql.j2",
        table_name="fbref_team_season_shooting",
        scope="context",
        partitioning=(),
        natural_key=("source_competition_id", "source_season_id", "team_key"),
        bronze_sources=("fbref_team_shooting",),
        watermark_sources=("fbref_team_shooting",),
    ),
    FBrefSilverTable(
        task_id="team_season_misc",
        sql_file="dags/sql/silver/fbref_team_season_misc.sql.j2",
        table_name="fbref_team_season_misc",
        scope="context",
        partitioning=(),
        natural_key=("source_competition_id", "source_season_id", "team_key"),
        bronze_sources=("fbref_team_misc",),
        watermark_sources=("fbref_team_misc",),
    ),
    FBrefSilverTable(
        task_id="team_season_playing_time",
        sql_file="dags/sql/silver/fbref_team_season_playing_time.sql.j2",
        table_name="fbref_team_season_playing_time",
        scope="context",
        partitioning=(),
        natural_key=("source_competition_id", "source_season_id", "team_key"),
        bronze_sources=("fbref_team_playingtime",),
        watermark_sources=("fbref_team_playingtime",),
    ),
)

FBREF_SILVER_TABLES_BY_NAME: Dict[str, FBrefSilverTable] = {
    spec.table_name: spec for spec in FBREF_SILVER_TABLES
}
PARTITIONED_SILVER_TABLES: Tuple[FBrefSilverTable, ...] = tuple(
    spec for spec in FBREF_SILVER_TABLES if spec.partitioning
)
UNPARTITIONED_SILVER_TABLES: Tuple[FBrefSilverTable, ...] = tuple(
    spec for spec in FBREF_SILVER_TABLES if not spec.partitioning
)


# ---------------------------------------------------------------------------
# Fail-closed credentials, validation, and Trino connection helpers
# ---------------------------------------------------------------------------


def fbref_silver_password() -> str:
    """Return the dedicated ``src_fbref`` Trino password or fail closed."""
    password = os.environ.get(FBREF_TRINO_PASSWORD_ENV)
    if not password or not str(password).strip():
        raise RuntimeError(
            f"FBref Silver requires a non-empty {FBREF_TRINO_PASSWORD_ENV}"
        )
    return str(password)


def _validate_identifier(name: str, context: str = "identifier") -> str:
    """Validate a SQL identifier strictly to prevent injection."""
    if not isinstance(name, str) or not name:
        raise ValueError(f"SQL {context} must be a non-empty string, got {name!r}")
    if len(name) > 128:
        raise ValueError(
            f"SQL {context} too long: {len(name)} chars (max 128)"
        )
    if not _IDENTIFIER_RE.match(name):
        raise ValueError(
            f"Invalid SQL {context}: '{name}'. Must match [a-zA-Z_][a-zA-Z0-9_]*"
        )
    if name.upper() in _DANGEROUS_KEYWORDS:
        raise ValueError(f"SQL {context} '{name}' is a reserved keyword")
    return name


def _sql_str(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sql_in(values: Iterable[str]) -> str:
    return ", ".join(_sql_str(v) for v in values)


def _normalize_control_run_id(value: Any) -> str:
    """Validate and canonicalize ``control_run_id`` as a UUID string."""
    if value is None or not str(value).strip():
        raise ValueError("control_run_id must be a non-empty UUID")
    try:
        return str(uuid.UUID(str(value).strip()))
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError(f"control_run_id must be a valid UUID, got {value!r}") from exc


def _normalize_season_slugs(raw: Any) -> Tuple[str, ...]:
    """Validate and normalize optional ``season_slugs`` DagRun parameter."""
    if raw is None or raw == []:
        return ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
        raise ValueError(
            f"season_slugs must be a list/tuple of non-empty strings, got {raw!r}"
        )
    seen: set[str] = set()
    normalized: List[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise ValueError(f"season_slugs entries must be strings, got {item!r}")
        slug = item.strip()
        if _RAW_SEASON_RANGE_RE.fullmatch(slug):
            raise ValueError(
                f"Pass season slug (e.g. '2526') rather than raw source_season_id {item!r}"
            )
        if not slug or not _SEASON_SLUG_RE.fullmatch(slug):
            raise ValueError(
                f"Invalid season slug {item!r}; expected [A-Za-z0-9_-]{{1,32}}"
            )
        if slug not in seen:
            seen.add(slug)
            normalized.append(slug)
    return tuple(sorted(normalized))


def _raise_task_error(message: str) -> None:
    """Raise ``AirflowException`` inside Airflow, or ``RuntimeError`` standalone."""
    try:
        from airflow.exceptions import AirflowException
    except ImportError:
        raise RuntimeError(message)
    raise AirflowException(message)


def _execute(conn: Any, sql: str, *, fetch: bool = False) -> Optional[List[Tuple[Any, ...]]]:
    """Execute one SQL statement and consume results so Trino commits cleanly."""
    cursor = conn.cursor()
    try:
        logger.debug("Executing Trino SQL: %s", sql[:240])
        cursor.execute(sql)
        rows = cursor.fetchall()
        return list(rows) if fetch else None
    finally:
        cursor.close()


def _open_trino_connection(
    *,
    catalog: str = SILVER_CATALOG,
    user: str = FBREF_TRINO_USER,
    verify_principal: bool = True,
):
    """Open an HTTPS Trino connection strictly authenticated as ``src_fbref``.

    Fails closed if ``user != 'src_fbref'``, if ``TRINO_SRC_FBREF_PASSWORD``
    is missing/empty, or if ``SELECT current_user`` does not confirm ``src_fbref``.
    """
    if user != FBREF_TRINO_USER:
        raise RuntimeError(
            f"FBref Silver must connect as {FBREF_TRINO_USER!r}, got {user!r}"
        )
    password = fbref_silver_password()
    import trino

    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8443")),
        user=FBREF_TRINO_USER,
        catalog=catalog,
        http_scheme="https",
        auth=trino.auth.BasicAuthentication(FBREF_TRINO_USER, password),
        verify=False,
        source=FBREF_TRINO_SOURCE,
        session_properties=dict(FBREF_TRINO_SESSION_PROPERTIES),
    )
    if verify_principal:
        try:
            rows = _execute(conn, "SELECT current_user", fetch=True) or []
            current_user = str(rows[0][0]).strip() if rows and rows[0] else ""
            if current_user != FBREF_TRINO_USER:
                raise RuntimeError(
                    f"Trino principal mismatch: expected {FBREF_TRINO_USER!r}, "
                    f"got {current_user!r}"
                )
        except Exception:
            try:
                conn.close()
            except Exception:
                logger.warning("Failed closing Trino connection after auth error")
            raise
    return conn


def _resolve_sql_path(sql_file: str) -> Path:
    path = Path(sql_file)
    if path.is_absolute():
        return path
    candidate = REPO_ROOT / path
    if candidate.is_file():
        return candidate
    airflow_candidate = Path("/opt/airflow") / path
    if airflow_candidate.is_file():
        return airflow_candidate
    return candidate


def template_sql_sha256(sql_file: str) -> str:
    """Return the SHA-256 hex digest of a Silver ``.sql.j2`` template."""
    path = _resolve_sql_path(sql_file)
    if not path.is_file():
        raise FileNotFoundError(f"FBref Silver SQL template not found: {path}")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def render_fbref_silver_sql(
    table_name: str,
    *,
    control_run_id: str,
    season_slugs: Optional[Sequence[str]] = None,
) -> str:
    """Render one Charter §8 ``.sql.j2`` template with strict Jinja variables."""
    import jinja2

    if table_name not in FBREF_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown FBref Silver table: {table_name!r}")
    spec = FBREF_SILVER_TABLES_BY_NAME[table_name]
    normalized_run_id = _normalize_control_run_id(control_run_id)
    normalized_slugs = _normalize_season_slugs(list(season_slugs) if season_slugs else ())

    sql_path = _resolve_sql_path(spec.sql_file)
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    tmpl = env.from_string(sql_path.read_text(encoding="utf-8"))
    kwargs: Dict[str, Any] = {"control_run_id": normalized_run_id}
    if spec.partitioning:
        kwargs["season_slugs"] = list(normalized_slugs)
    rendered = tmpl.render(**kwargs).strip()
    if rendered.endswith(";"):
        rendered = rendered[:-1].rstrip()
    if not rendered:
        raise ValueError(f"Rendered SQL is empty for {table_name}")
    return rendered


# ---------------------------------------------------------------------------
# Timestamp, season slug, and context helpers
# ---------------------------------------------------------------------------


def _coerce_utc_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        dt = (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        )
        # Strip datetime subclasses (e.g. Pendulum DateTime in Airflow context) so
        # timedelta subtraction always preserves stdlib tzinfo=timezone.utc.
        return datetime(
            dt.year,
            dt.month,
            dt.day,
            dt.hour,
            dt.minute,
            dt.second,
            dt.microsecond,
            timezone.utc,
        )
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        dt = (
            parsed.replace(tzinfo=timezone.utc)
            if parsed.tzinfo is None
            else parsed.astimezone(timezone.utc)
        )
        return datetime(
            dt.year,
            dt.month,
            dt.day,
            dt.hour,
            dt.minute,
            dt.second,
            dt.microsecond,
            timezone.utc,
        )
    raise ValueError(f"Unsupported timestamp value: {value!r}")


def _reference_utc_now(context: Mapping[str, Any]) -> datetime:
    for key in ("data_interval_end", "logical_date"):
        candidate = context.get(key)
        if isinstance(candidate, datetime):
            return _coerce_utc_datetime(candidate)
    return datetime.now(timezone.utc)


def _season_slug_expr(col: str) -> str:
    return (
        "CASE "
        f"WHEN REGEXP_LIKE(TRIM({col}), '^\\d{{4}}[-–]\\d{{4}}$') "
        f"THEN SUBSTR(TRIM({col}), 3, 2) || SUBSTR(TRIM({col}), 8, 2) "
        f"ELSE TRIM({col}) END"
    )


def _map_season_slugs_to_years(season_slugs: Sequence[str]) -> Tuple[int, ...]:
    """Map slug strings ('2526', '2025') to Bronze BIGINT ``season`` years."""
    if not season_slugs:
        return ()
    years: set[int] = set()
    for slug in season_slugs:
        if len(slug) == 4 and slug.isdigit():
            n = int(slug)
            yy = int(slug[:2])
            zz = int(slug[2:])
            matched = False
            if ((yy + 1) % 100) == zz:
                years.add((1900 + yy) if yy >= 80 else (2000 + yy))
                matched = True
            if 1900 <= n <= 2099:
                years.add(n)
                matched = True
            if not matched:
                return ()
        else:
            return ()
    return tuple(sorted(years))


def _bronze_season_filter(
    alias: str,
    season_slugs: Sequence[str],
    *,
    has_season_col: bool = True,
) -> str:
    if not season_slugs:
        return ""
    clauses: List[str] = []
    if has_season_col:
        years = _map_season_slugs_to_years(season_slugs)
        if years:
            clauses.append(
                f"{alias}.season IN ({', '.join(str(y) for y in years)})"
            )
    slug_expr = _season_slug_expr(f"{alias}.source_season_id")
    clauses.append(f"{slug_expr} IN ({_sql_in(season_slugs)})")
    return " AND " + " AND ".join(clauses)


def _target_scope_cte(
    control_run_id: str,
    season_slugs: Sequence[str] = (),
) -> str:
    run_id_sql = _sql_str(_normalize_control_run_id(control_run_id))
    season_filter = (
        f"\n          AND {_season_slug_expr('s.source_season_id')} IN ({_sql_in(season_slugs)})"
        if season_slugs
        else ""
    )
    return f"""target_scope AS (
    SELECT
        source_competition_id,
        source_season_id,
        season
    FROM (
        SELECT
            NULLIF(TRIM(s.source_competition_id), '') AS source_competition_id,
            NULLIF(TRIM(s.source_season_id), '') AS source_season_id,
            {_season_slug_expr('s.source_season_id')} AS season,
            ROW_NUMBER() OVER (
                PARTITION BY
                    NULLIF(TRIM(s.source_competition_id), ''),
                    NULLIF(TRIM(s.source_season_id), '')
                ORDER BY
                    CASE WHEN s.scope_kind = 'canonical' THEN 0 ELSE 1 END ASC,
                    s.exported_at DESC,
                    COALESCE(s.scope_hash, '') DESC
            ) AS scope_rn
        FROM iceberg.bronze.fbref_target_scope s
        WHERE s.source = 'fbref'
          AND s.control_run_id = {run_id_sql}
          AND s.eligible_male = true
          AND NULLIF(TRIM(s.source_competition_id), '') IS NOT NULL
          AND NULLIF(TRIM(s.source_season_id), '') IS NOT NULL{season_filter}
    ) d
    WHERE scope_rn = 1
)"""


def _match_spine_cte(season_slugs: Sequence[str] = ()) -> str:
    branches = []
    for tbl in _MATCH_SPINE_TABLES:
        extra = _bronze_season_filter("b", season_slugs)
        branches.append(
            f"""    SELECT
        NULLIF(TRIM(b.source_competition_id), '') AS source_competition_id,
        NULLIF(TRIM(b.source_season_id), '') AS source_season_id,
        NULLIF(TRIM(b.match_id), '') AS match_id
    FROM iceberg.bronze.{tbl} b
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
    WHERE NULLIF(TRIM(b.match_id), '') IS NOT NULL{extra}"""
        )
    return "match_spine AS (\n" + "\n    UNION\n".join(branches) + "\n)"


def _resolve_run_context(context: Mapping[str, Any]) -> Dict[str, Any]:
    """Read and validate the ``control_run_id`` pinned by ``check_fbref_bronze_ready``."""
    ti = context.get("ti")
    payload = None
    if ti is not None and hasattr(ti, "xcom_pull"):
        payload = ti.xcom_pull(task_ids=GATE_TASK_ID, key=XCOM_RUN_CONTEXT_KEY)
        if payload is None:
            payload = ti.xcom_pull(task_ids=GATE_TASK_ID)
    if not isinstance(payload, Mapping):
        _raise_task_error(
            f"Missing {XCOM_RUN_CONTEXT_KEY} from {GATE_TASK_ID}; refusing unpinned run"
        )
    try:
        control_run_id = _normalize_control_run_id(payload.get("control_run_id"))
        scope_hash = str(payload.get("scope_hash") or "").strip()
        if not scope_hash:
            raise ValueError("scope_hash must be non-empty")
        season_slugs = _normalize_season_slugs(payload.get("season_slugs") or ())
    except Exception as exc:
        _raise_task_error(f"Invalid {XCOM_RUN_CONTEXT_KEY} payload: {exc}")
    return {
        "control_run_id": control_run_id,
        "scope_hash": scope_hash,
        "season_slugs": season_slugs,
    }


def _dag_run_id_from_context(context: Mapping[str, Any]) -> str:
    run_id = context.get("run_id")
    if run_id and str(run_id).strip():
        return str(run_id).strip()
    dag_run = context.get("dag_run")
    dr_id = getattr(dag_run, "run_id", None) if dag_run is not None else None
    if dr_id and str(dr_id).strip():
        return str(dr_id).strip()
    _raise_task_error("Missing dag_run_id in task context")
    raise AssertionError("unreachable")


def _bool_param(params: Mapping[str, Any], name: str) -> bool:
    val = params.get(name, False)
    if not isinstance(val, bool):
        raise ValueError(f"Parameter {name!r} must be a boolean, got {val!r}")
    return val


# ---------------------------------------------------------------------------
# Gate: check_fbref_bronze_ready (ShortCircuitOperator)
# ---------------------------------------------------------------------------

_SCOPE_GENERATIONS_SQL = """
SELECT
    TRIM(control_run_id) AS control_run_id,
    MIN(TRIM(scope_hash)) AS scope_hash,
    MAX(exported_at) AS exported_at,
    COUNT_IF(eligible_male = true) AS eligible_male_rows
FROM iceberg.bronze.fbref_target_scope
WHERE source = 'fbref'
  AND control_run_id IS NOT NULL
  AND TRIM(control_run_id) <> ''
GROUP BY TRIM(control_run_id)
HAVING COUNT_IF(eligible_male = true) > 0
   AND COUNT(DISTINCT NULLIF(TRIM(scope_hash), '')) = 1
   AND COUNT_IF(scope_hash IS NULL OR TRIM(scope_hash) = '') = 0
ORDER BY exported_at DESC, control_run_id DESC
LIMIT 2
""".strip()


def _build_gate_anchor_check_sql(
    control_run_id: str,
    season_slugs: Sequence[str],
) -> str:
    scope_cte = _target_scope_cte(control_run_id, season_slugs)
    spine_cte = _match_spine_cte(season_slugs)
    sched_filter = _bronze_season_filter("b", season_slugs)
    return f"""WITH
{scope_cte},
{spine_cte}
SELECT
    EXISTS (SELECT 1 FROM match_spine) AS has_matches,
    EXISTS (
        SELECT 1
        FROM iceberg.bronze.fbref_schedule b
        INNER JOIN target_scope ts
          ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
         AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
        WHERE (
            NULLIF(REGEXP_EXTRACT(COALESCE(b.match_url, ''), '/matches/([a-f0-9]{{8}})/', 1), '') IS NOT NULL
            OR NULLIF(TRIM(b.home), '') IS NOT NULL
            OR NULLIF(TRIM(b.away), '') IS NOT NULL
        ){sched_filter}
    ) AS has_schedule
""".strip()


def _find_active_conflicting_dags() -> List[Tuple[str, str, str]]:
    """Return active ``running`` DAG runs that write FBref Bronze or compact Iceberg."""
    try:
        from airflow.models.dagrun import DagRun
        from airflow.utils.session import create_session
    except ImportError:
        return []

    with create_session() as session:
        rows = (
            session.query(DagRun.dag_id, DagRun.run_id, DagRun.state)
            .filter(
                DagRun.dag_id.in_(FBREF_CONFLICTING_DAG_IDS),
                DagRun.state == "running",
            )
            .order_by(DagRun.dag_id, DagRun.run_id)
            .all()
        )
    return [(str(dag_id), str(run_id), str(state)) for dag_id, run_id, state in rows]


def _build_semantic_scope_sql(control_run_id: str) -> str:
    """Select canonical eligible_male scope rows without control_run_id/exported_at."""
    run_id_sql = _sql_str(_normalize_control_run_id(control_run_id))
    return f"""SELECT
    source_competition_id,
    source_season_id,
    legacy_league,
    competition_name
FROM (
    SELECT
        NULLIF(TRIM(s.source_competition_id), '') AS source_competition_id,
        NULLIF(TRIM(s.source_season_id), '') AS source_season_id,
        NULLIF(TRIM(s.legacy_league), '') AS legacy_league,
        NULLIF(TRIM(s.competition_name), '') AS competition_name,
        ROW_NUMBER() OVER (
            PARTITION BY
                NULLIF(TRIM(s.source_competition_id), ''),
                NULLIF(TRIM(s.source_season_id), '')
            ORDER BY
                CASE WHEN s.scope_kind = 'canonical' THEN 0 ELSE 1 END ASC,
                s.exported_at DESC,
                COALESCE(s.scope_hash, '') DESC
        ) AS scope_rn
    FROM iceberg.bronze.fbref_target_scope s
    WHERE s.source = 'fbref'
      AND s.control_run_id = {run_id_sql}
      AND s.eligible_male = true
      AND NULLIF(TRIM(s.source_competition_id), '') IS NOT NULL
      AND NULLIF(TRIM(s.source_season_id), '') IS NOT NULL
) d
WHERE scope_rn = 1
ORDER BY source_competition_id, source_season_id""".strip()


def _compute_semantic_scope_hash(rows: Sequence[Tuple[Any, ...]]) -> str:
    """Compute a deterministic SHA-256 over eligible scope membership and attributes."""
    normalized = sorted(
        (
            str(row[0]).strip(),
            str(row[1]).strip(),
            "" if row[2] is None else str(row[2]).strip(),
            "" if row[3] is None else str(row[3]).strip(),
        )
        for row in rows
    )
    payload = json.dumps(normalized, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def check_fbref_bronze_ready(**context: Any) -> bool:
    """ShortCircuit gate: verify no conflicting writer, fresh scope, and Bronze anchors.

    Selects the latest valid, immutable generation in ``iceberg.bronze.fbref_target_scope``,
    computes a semantic ``scope_hash`` independent of ``control_run_id``/``exported_at``,
    and pins one ``control_run_id`` + ``scope_hash`` + normalized ``season_slugs``
    in XCom (``fbref_silver_run_context``) for the entire DagRun.

    Raises (triggering Airflow retries) when any FBref Bronze writer or daily
    Iceberg maintenance DAG is actively ``running``.

    Returns ``False`` (skipping all downstream tasks cleanly) when:
      1. No valid immutable generation exists in ``fbref_target_scope``;
      2. Latest ``exported_at`` is older than ``max_scope_age_hours`` (default 48h,
         bypassed when ``force_rebuild=True``);
      3. Latest ``eligible_male`` count drops below 95% of the previous generation
         (bypassed when ``allow_shrink=True``);
      4. Semantic eligible scope query returns 0 rows;
      5. Core Bronze anchors (``match_spine`` or ``fbref_schedule``) have 0 scoped rows.
    """
    params = context.get("params") or {}
    force_rebuild = _bool_param(params, "force_rebuild")
    allow_shrink = _bool_param(params, "allow_shrink")
    season_slugs = _normalize_season_slugs(params.get("season_slugs"))

    active_conflicts = _find_active_conflicting_dags()
    if active_conflicts:
        formatted = ", ".join(
            f"{dag_id}:{run_id}({state})" for dag_id, run_id, state in active_conflicts
        )
        logger.warning("FBref Silver gate blocked by active DAG runs: %s", formatted)
        _raise_task_error(
            f"FBref Silver gate blocked: active conflicting DAG run(s) {formatted}"
        )

    conn = _open_trino_connection()
    try:
        rows = _execute(conn, _SCOPE_GENERATIONS_SQL, fetch=True) or []
        if not rows:
            logger.warning(
                "FBref Silver gate SKIP: bronze.fbref_target_scope has no valid immutable generation"
            )
            return False

        raw_run_id, raw_scope_hash, raw_exported_at, raw_eligible = rows[0]
        control_run_id = _normalize_control_run_id(raw_run_id)
        bronze_scope_hash = str(raw_scope_hash).strip()
        exported_at = _coerce_utc_datetime(raw_exported_at)
        latest_eligible = int(raw_eligible)

        ref_now = _reference_utc_now(context)
        min_fresh_at = ref_now - timedelta(hours=DEFAULT_MAX_SCOPE_AGE_HOURS)
        if not force_rebuild and exported_at < min_fresh_at:
            logger.warning(
                "FBref Silver gate SKIP: latest control_run_id=%s exported_at=%s is stale "
                "(ref_utc=%s, min_fresh_at=%s)",
                control_run_id,
                exported_at.isoformat(),
                ref_now.isoformat(),
                min_fresh_at.isoformat(),
            )
            return False

        if len(rows) > 1:
            prev_run_id = str(rows[1][0])
            prev_eligible = int(rows[1][3] or 0)
            if prev_eligible > 0 and latest_eligible < MIN_COMPLETENESS_RATIO * prev_eligible:
                if not allow_shrink:
                    logger.warning(
                        "FBref Silver gate SKIP: control_run_id=%s eligible_male=%d "
                        "(< %.0f%% of previous %s eligible=%d)",
                        control_run_id,
                        latest_eligible,
                        MIN_COMPLETENESS_RATIO * 100,
                        prev_run_id,
                        prev_eligible,
                    )
                    return False
                logger.warning(
                    "FBref Silver gate OVERRIDE (allow_shrink=True): control_run_id=%s "
                    "eligible_male=%d (< %.0f%% of previous %s eligible=%d)",
                    control_run_id,
                    latest_eligible,
                    MIN_COMPLETENESS_RATIO * 100,
                    prev_run_id,
                    prev_eligible,
                )

        scope_rows = (
            _execute(conn, _build_semantic_scope_sql(control_run_id), fetch=True) or []
        )
        if not scope_rows:
            logger.warning(
                "FBref Silver gate SKIP: control_run_id=%s returned 0 eligible_male scope rows",
                control_run_id,
            )
            return False
        scope_hash = _compute_semantic_scope_hash(scope_rows)

        anchor_rows = (
            _execute(
                conn,
                _build_gate_anchor_check_sql(control_run_id, season_slugs),
                fetch=True,
            )
            or []
        )
    finally:
        conn.close()

    has_matches = bool(anchor_rows and anchor_rows[0][0])
    has_schedule = bool(anchor_rows and anchor_rows[0][1])
    if not has_matches or not has_schedule:
        logger.warning(
            "FBref Silver gate SKIP: empty Bronze anchors for control_run_id=%s "
            "season_slugs=%s (has_matches=%s, has_schedule=%s)",
            control_run_id,
            list(season_slugs),
            has_matches,
            has_schedule,
        )
        return False

    run_context = {
        "control_run_id": control_run_id,
        "scope_hash": scope_hash,
        "bronze_scope_hash": bronze_scope_hash,
        "exported_at": exported_at.isoformat(),
        "eligible_male_rows": latest_eligible,
        "season_slugs": list(season_slugs),
    }
    ti = context.get("ti")
    if ti is not None and hasattr(ti, "xcom_push"):
        ti.xcom_push(key=XCOM_RUN_CONTEXT_KEY, value=run_context)

    logger.info(
        "FBref Silver gate PASS: control_run_id=%s scope_hash=%s bronze_scope_hash=%s "
        "eligible=%d season_slugs=%s force_rebuild=%s allow_shrink=%s",
        control_run_id,
        scope_hash,
        bronze_scope_hash,
        latest_eligible,
        list(season_slugs),
        force_rebuild,
        allow_shrink,
    )
    return True


# ---------------------------------------------------------------------------
# ops.fbref_silver_build_state & watermark / dirty-partition detection
# ---------------------------------------------------------------------------


def build_state_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS {BUILD_STATE_TABLE} (
    table_name VARCHAR,
    partition_key VARCHAR,
    control_run_id VARCHAR,
    scope_hash VARCHAR,
    bronze_max_ingested_at VARCHAR,
    bronze_row_count BIGINT,
    bronze_batch_count BIGINT,
    bronze_watermark_hash VARCHAR,
    sql_sha256 VARCHAR,
    silver_row_count BIGINT,
    built_at TIMESTAMP(6) WITH TIME ZONE,
    dag_run_id VARCHAR
) WITH (format = 'PARQUET')""".strip()


def _table_exists(conn: Any, catalog: str, schema: str, table_name: str) -> bool:
    _validate_identifier(catalog, "catalog")
    _validate_identifier(schema, "schema")
    _validate_identifier(table_name, "table")
    rows = (
        _execute(
            conn,
            f"SELECT table_name FROM {catalog}.information_schema.tables "
            f"WHERE table_schema = {_sql_str(schema)} "
            f"AND table_name = {_sql_str(table_name)}",
            fetch=True,
        )
        or []
    )
    return bool(rows)


def _ensure_build_infrastructure(conn: Any) -> None:
    _execute(conn, f"CREATE SCHEMA IF NOT EXISTS {SILVER_CATALOG}.{SILVER_SCHEMA}")
    _execute(conn, f"CREATE SCHEMA IF NOT EXISTS {SILVER_CATALOG}.{OPS_SCHEMA}")
    _execute(conn, build_state_ddl())


def _read_build_state(conn: Any, table_name: str) -> Dict[str, Dict[str, Any]]:
    rows = (
        _execute(
            conn,
            f"SELECT partition_key, control_run_id, scope_hash, "
            f"bronze_max_ingested_at, bronze_row_count, bronze_batch_count, "
            f"bronze_watermark_hash, sql_sha256, silver_row_count "
            f"FROM {BUILD_STATE_TABLE} "
            f"WHERE table_name = {_sql_str(table_name)}",
            fetch=True,
        )
        or []
    )
    state: Dict[str, Dict[str, Any]] = {}
    for (
        partition_key,
        control_run_id,
        scope_hash,
        max_ts,
        row_count,
        batch_count,
        wm_hash,
        sql_sha,
        silver_rows,
    ) in rows:
        state[str(partition_key)] = {
            "control_run_id": str(control_run_id or ""),
            "scope_hash": str(scope_hash or ""),
            "bronze_max_ingested_at": None if max_ts is None else str(max_ts),
            "bronze_row_count": int(row_count or 0),
            "bronze_batch_count": int(batch_count or 0),
            "bronze_watermark_hash": str(wm_hash or ""),
            "sql_sha256": str(sql_sha or ""),
            "silver_row_count": int(silver_rows or 0),
        }
    return state


def _write_build_state_row(
    conn: Any,
    *,
    table_name: str,
    partition_key: str,
    control_run_id: str,
    scope_hash: str,
    max_ingested_at: Optional[str],
    bronze_row_count: int,
    bronze_batch_count: int,
    watermark_hash: str,
    sql_sha256: str,
    silver_row_count: int,
    dag_run_id: str,
) -> None:
    ts_sql = (
        "CAST(NULL AS VARCHAR)"
        if max_ingested_at is None
        else _sql_str(max_ingested_at)
    )
    _execute(
        conn,
        f"MERGE INTO {BUILD_STATE_TABLE} target\n"
        "USING (\n"
        "    SELECT\n"
        f"        {_sql_str(table_name)} AS table_name,\n"
        f"        {_sql_str(partition_key)} AS partition_key,\n"
        f"        {_sql_str(control_run_id)} AS control_run_id,\n"
        f"        {_sql_str(scope_hash)} AS scope_hash,\n"
        f"        {ts_sql} AS bronze_max_ingested_at,\n"
        f"        CAST({int(bronze_row_count)} AS BIGINT) AS bronze_row_count,\n"
        f"        CAST({int(bronze_batch_count)} AS BIGINT) AS bronze_batch_count,\n"
        f"        {_sql_str(watermark_hash)} AS bronze_watermark_hash,\n"
        f"        {_sql_str(sql_sha256)} AS sql_sha256,\n"
        f"        CAST({int(silver_row_count)} AS BIGINT) AS silver_row_count,\n"
        "        CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) AS built_at,\n"
        f"        {_sql_str(dag_run_id)} AS dag_run_id\n"
        ") src\n"
        "ON (target.table_name = src.table_name AND target.partition_key = src.partition_key)\n"
        "WHEN MATCHED THEN UPDATE SET\n"
        "    control_run_id = src.control_run_id,\n"
        "    scope_hash = src.scope_hash,\n"
        "    bronze_max_ingested_at = src.bronze_max_ingested_at,\n"
        "    bronze_row_count = src.bronze_row_count,\n"
        "    bronze_batch_count = src.bronze_batch_count,\n"
        "    bronze_watermark_hash = src.bronze_watermark_hash,\n"
        "    sql_sha256 = src.sql_sha256,\n"
        "    silver_row_count = src.silver_row_count,\n"
        "    built_at = src.built_at,\n"
        "    dag_run_id = src.dag_run_id\n"
        "WHEN NOT MATCHED THEN INSERT (\n"
        "    table_name, partition_key, control_run_id, scope_hash,\n"
        "    bronze_max_ingested_at, bronze_row_count, bronze_batch_count,\n"
        "    bronze_watermark_hash, sql_sha256, silver_row_count, built_at, dag_run_id\n"
        ") VALUES (\n"
        "    src.table_name, src.partition_key, src.control_run_id, src.scope_hash,\n"
        "    src.bronze_max_ingested_at, src.bronze_row_count, src.bronze_batch_count,\n"
        "    src.bronze_watermark_hash, src.sql_sha256, src.silver_row_count,\n"
        "    src.built_at, src.dag_run_id\n"
        ")",
    )


def _delete_build_state_partitions(
    conn: Any,
    *,
    table_name: str,
    partition_keys: Sequence[str],
) -> None:
    if not partition_keys:
        return
    _execute(
        conn,
        f"DELETE FROM {BUILD_STATE_TABLE} "
        f"WHERE table_name = {_sql_str(table_name)} "
        f"AND partition_key IN ({_sql_in(partition_keys)})",
    )


def _compute_watermark_hash(
    *,
    table_name: str,
    control_run_id: str,
    scope_hash: str,
    source_signals: Mapping[str, Tuple[Optional[str], int, int]],
) -> Tuple[str, Optional[str], int, int]:
    """Return ``(watermark_hash, max_ts, total_rows, total_batches)``."""
    ordered = []
    timestamps: List[str] = []
    total_rows = 0
    total_batches = 0
    for src in sorted(source_signals):
        max_ts, rows, batches = source_signals[src]
        if max_ts is not None:
            timestamps.append(max_ts)
        total_rows += int(rows)
        total_batches += int(batches)
        ordered.append(
            {
                "source": src,
                "max_ts": max_ts,
                "rows": int(rows),
                "batches": int(batches),
            }
        )
    payload: Dict[str, Any] = {
        "table_name": table_name,
        "scope_hash": scope_hash,
        "sources": ordered,
    }
    if table_name == "fbref_competition_seasons":
        payload["control_run_id"] = control_run_id
    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    overall_max_ts = max(timestamps) if timestamps else None
    return digest, overall_max_ts, total_rows, total_batches


def _partitioned_watermark_sql(
    spec: FBrefSilverTable,
    *,
    control_run_id: str,
    season_slugs: Sequence[str],
) -> str:
    scope_cte = _target_scope_cte(control_run_id, season_slugs)
    branches = []
    for src in spec.watermark_sources:
        _validate_identifier(src, "bronze source")
        season_filter = _bronze_season_filter("b", season_slugs)
        branches.append(
            f"""SELECT
    {_sql_str(src)} AS src_table,
    ts.season AS season,
    CAST(MAX(b._ingested_at) AS VARCHAR) AS max_ts,
    COUNT(*) AS row_count,
    COUNT(DISTINCT b._batch_id) AS batch_count
FROM iceberg.bronze.{src} b
INNER JOIN target_scope ts
  ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
 AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
WHERE 1 = 1{season_filter}
GROUP BY ts.season"""
        )
    return f"WITH\n{scope_cte}\n" + "\nUNION ALL\n".join(branches)


def _unpartitioned_watermark_sql(
    spec: FBrefSilverTable,
    *,
    control_run_id: str,
) -> str:
    if spec.table_name == "fbref_competition_seasons":
        run_id_sql = _sql_str(_normalize_control_run_id(control_run_id))
        return f"""SELECT
    'fbref_target_scope' AS src_table,
    CAST(MAX(exported_at) AS VARCHAR) AS max_ts,
    COUNT(*) AS row_count,
    COUNT(DISTINCT control_run_id) AS batch_count
FROM iceberg.bronze.fbref_target_scope
WHERE source = 'fbref'
  AND control_run_id = {run_id_sql}
  AND eligible_male = true
  AND NULLIF(TRIM(source_competition_id), '') IS NOT NULL
  AND NULLIF(TRIM(source_season_id), '') IS NOT NULL""".strip()

    scope_cte = _target_scope_cte(control_run_id)
    branches = []
    for src in spec.watermark_sources:
        _validate_identifier(src, "bronze source")
        if src == "fbref_squad_roster" and spec.table_name == "fbref_squad_rosters":
            branches.append(
                """SELECT
    'fbref_squad_roster' AS src_table,
    CAST(MAX(b._ingested_at) AS VARCHAR) AS max_ts,
    COUNT(*) AS row_count,
    COUNT(DISTINCT b._batch_id) AS batch_count
FROM iceberg.bronze.fbref_squad_roster b
LEFT JOIN target_scope ts
  ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
 AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
WHERE ts.source_competition_id IS NOT NULL
   OR (
       NULLIF(TRIM(b.source_competition_id), '') IS NULL
       AND NULLIF(TRIM(b.source_season_id), '') IS NOT NULL
       AND NULLIF(TRIM(b.squad_id), '') IS NOT NULL
   )"""
            )
        else:
            branches.append(
                f"""SELECT
    {_sql_str(src)} AS src_table,
    CAST(MAX(b._ingested_at) AS VARCHAR) AS max_ts,
    COUNT(*) AS row_count,
    COUNT(DISTINCT b._batch_id) AS batch_count
FROM iceberg.bronze.{src} b
INNER JOIN target_scope ts
  ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
 AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')"""
            )
    return f"WITH\n{scope_cte}\n" + "\nUNION ALL\n".join(branches)


def _fetch_partitioned_watermarks(
    conn: Any,
    spec: FBrefSilverTable,
    *,
    control_run_id: str,
    scope_hash: str,
    season_slugs: Sequence[str],
) -> Dict[str, Tuple[str, Optional[str], int, int]]:
    rows = (
        _execute(
            conn,
            _partitioned_watermark_sql(
                spec, control_run_id=control_run_id, season_slugs=season_slugs
            ),
            fetch=True,
        )
        or []
    )
    by_season: Dict[str, Dict[str, Tuple[Optional[str], int, int]]] = {}
    for src_table, season, max_ts, row_count, batch_count in rows:
        if season is None or not str(season).strip():
            continue
        slug = str(season).strip()
        by_season.setdefault(slug, {})[str(src_table)] = (
            None if max_ts is None else str(max_ts),
            int(row_count or 0),
            int(batch_count or 0),
        )
    out: Dict[str, Tuple[str, Optional[str], int, int]] = {}
    for slug, signals in sorted(by_season.items()):
        out[slug] = _compute_watermark_hash(
            table_name=spec.table_name,
            control_run_id=control_run_id,
            scope_hash=scope_hash,
            source_signals=signals,
        )
    return out


def _fetch_unpartitioned_watermark(
    conn: Any,
    spec: FBrefSilverTable,
    *,
    control_run_id: str,
    scope_hash: str,
) -> Tuple[str, Optional[str], int, int]:
    rows = (
        _execute(
            conn,
            _unpartitioned_watermark_sql(spec, control_run_id=control_run_id),
            fetch=True,
        )
        or []
    )
    signals: Dict[str, Tuple[Optional[str], int, int]] = {}
    for src_table, max_ts, row_count, batch_count in rows:
        signals[str(src_table)] = (
            None if max_ts is None else str(max_ts),
            int(row_count or 0),
            int(batch_count or 0),
        )
    return _compute_watermark_hash(
        table_name=spec.table_name,
        control_run_id=control_run_id,
        scope_hash=scope_hash,
        source_signals=signals,
    )


def detect_dirty_partitions(
    *,
    live_exists: bool,
    state_by_season: Mapping[str, Mapping[str, Any]],
    bronze_watermarks: Mapping[str, Tuple[str, Optional[str], int, int]],
    sql_sha256: str,
    season_slugs: Sequence[str] = (),
    force_rebuild: bool = False,
) -> Tuple[List[str], List[str]]:
    """Return ``(dirty_seasons, vanished_seasons)`` for a partitioned Silver table."""
    dirty: List[str] = []
    for season in sorted(bronze_watermarks):
        wm_hash = bronze_watermarks[season][0]
        prev = state_by_season.get(season)
        if (
            force_rebuild
            or not live_exists
            or prev is None
            or prev.get("sql_sha256") != sql_sha256
            or prev.get("bronze_watermark_hash") != wm_hash
        ):
            dirty.append(season)

    in_scope = set(season_slugs) if season_slugs else None
    vanished = sorted(
        season
        for season in state_by_season
        if season != GLOBAL_PARTITION_KEY
        and (in_scope is None or season in in_scope)
        and season not in bronze_watermarks
    )
    return dirty, vanished


def should_rebuild_unpartitioned(
    *,
    live_exists: bool,
    state_by_key: Mapping[str, Mapping[str, Any]],
    bronze_watermark_hash: str,
    sql_sha256: str,
    force_rebuild: bool = False,
) -> bool:
    """Return True when an unpartitioned Silver table needs ``CREATE OR REPLACE``."""
    prev = state_by_key.get(GLOBAL_PARTITION_KEY)
    return (
        force_rebuild
        or not live_exists
        or prev is None
        or prev.get("sql_sha256") != sql_sha256
        or prev.get("bronze_watermark_hash") != bronze_watermark_hash
    )


# ---------------------------------------------------------------------------
# Hybrid Silver materialization: stage + completeness guard + DELETE/INSERT vs COR
# ---------------------------------------------------------------------------


def _parse_show_create_partitioning(ddl: str) -> set[str]:
    match = re.search(
        r"partitioning\s*=\s*ARRAY\s*\[([^\]]+)\]",
        ddl,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not match:
        return set()
    entries = re.findall(r"['\"]([^'\"]+)['\"]", match.group(1))
    return {entry.strip().lower() for entry in entries if entry.strip()}


def _describe_table_schema(
    conn: Any,
    catalog: str,
    schema: str,
    table_name: str,
    *,
    expected_partition_col: Optional[str] = None,
) -> List[Tuple[str, str]]:
    _validate_identifier(catalog, "catalog")
    _validate_identifier(schema, "schema")
    _validate_identifier(table_name, "table")
    rows = _execute(conn, f"DESCRIBE {catalog}.{schema}.{table_name}", fetch=True) or []
    cols: List[Tuple[str, str]] = []
    has_extra = False
    partition_cols: set[str] = set()
    for row in rows:
        if not row or not str(row[0]).strip():
            continue
        col_name = str(row[0]).strip().lower()
        col_type = str(row[1]).strip().lower()
        cols.append((col_name, col_type))
        if len(row) > 2:
            has_extra = True
            extra = str(row[2] or "").strip().lower()
            if "partition key" in extra:
                partition_cols.add(col_name)
    if expected_partition_col and has_extra:
        # Trino Iceberg connector leaves DESCRIBE Extra blank; fall back to SHOW CREATE TABLE.
        if not partition_cols:
            ddl_rows = (
                _execute(
                    conn,
                    f"SHOW CREATE TABLE {catalog}.{schema}.{table_name}",
                    fetch=True,
                )
                or []
            )
            ddl = "\n".join(str(r[0]) for r in ddl_rows if r and r[0])
            partition_cols = _parse_show_create_partitioning(ddl)
        if expected_partition_col.lower() not in partition_cols:
            _raise_task_error(
                f"{catalog}.{schema}.{table_name}: expected partition key "
                f"{expected_partition_col!r}, got {sorted(partition_cols)}"
            )
    return cols


def _drop_stage_quietly(conn: Any, stage_fqn: str, *, active_exc: bool) -> None:
    try:
        _execute(conn, f"DROP TABLE IF EXISTS {stage_fqn}")
    except Exception as drop_exc:
        if active_exc:
            logger.warning(
                "Failed dropping stage table %s during error cleanup: %s",
                stage_fqn,
                drop_exc,
            )
        else:
            raise


def _materialize_partitioned_table(
    conn: Any,
    spec: FBrefSilverTable,
    *,
    control_run_id: str,
    scope_hash: str,
    season_slugs: Tuple[str, ...],
    force_rebuild: bool,
    allow_shrink: bool,
    dag_run_id: str,
) -> Dict[str, Any]:
    full_table = f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}"
    stage_name = f"{spec.table_name}__silver_stage"
    _validate_identifier(stage_name, "stage table")
    stage_fqn = f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{stage_name}"

    sql_sha = template_sql_sha256(spec.sql_file)
    live_exists = _table_exists(conn, SILVER_CATALOG, SILVER_SCHEMA, spec.table_name)
    state_by_season = _read_build_state(conn, spec.table_name)
    watermarks = _fetch_partitioned_watermarks(
        conn,
        spec,
        control_run_id=control_run_id,
        scope_hash=scope_hash,
        season_slugs=season_slugs,
    )
    dirty_seasons, vanished_seasons = detect_dirty_partitions(
        live_exists=live_exists,
        state_by_season=state_by_season,
        bronze_watermarks=watermarks,
        sql_sha256=sql_sha,
        season_slugs=season_slugs,
        force_rebuild=force_rebuild,
    )

    if vanished_seasons:
        if not allow_shrink:
            _raise_task_error(
                f"{full_table}: previously built season partition(s) vanished from Bronze "
                f"{vanished_seasons} (pass allow_shrink=True to prune)"
            )
        logger.warning(
            "%s: pruning vanished season partition(s) %s (allow_shrink=True)",
            full_table,
            vanished_seasons,
        )
        if live_exists:
            _execute(
                conn,
                f"DELETE FROM {full_table} WHERE season IN ({_sql_in(vanished_seasons)})",
            )
        _delete_build_state_partitions(
            conn, table_name=spec.table_name, partition_keys=vanished_seasons
        )

    if not dirty_seasons:
        logger.info(
            "%s: skipped_unchanged (season_slugs=%s)",
            full_table,
            list(season_slugs),
        )
        return {
            "table": full_table,
            "status": "skipped_unchanged",
            "rebuilt_seasons": [],
            "pruned_seasons": vanished_seasons,
            "control_run_id": control_run_id,
        }

    live_counts: Dict[str, int] = {}
    if live_exists:
        live_rows = (
            _execute(
                conn,
                f"SELECT season, COUNT(*) FROM {full_table} "
                f"WHERE season IN ({_sql_in(dirty_seasons)}) GROUP BY season",
                fetch=True,
            )
            or []
        )
        live_counts = {str(r[0]): int(r[1]) for r in live_rows if r[0] is not None}

    rebuilt_counts: Dict[str, int] = {}
    for season in dirty_seasons:
        wm_hash, max_ts, bronze_rows, bronze_batches = watermarks[season]
        rendered_sql = render_fbref_silver_sql(
            spec.table_name,
            control_run_id=control_run_id,
            season_slugs=[season],
        )
        _execute(conn, f"DROP TABLE IF EXISTS {stage_fqn}")
        stage_created = False
        caught_exc = False
        try:
            stage_created = True
            _execute(
                conn,
                f"CREATE TABLE {stage_fqn} WITH (format = 'PARQUET') AS\n"
                "SELECT *, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) "
                "AS _silver_created_at\n"
                f"FROM (\n{rendered_sql}\n) AS __fbref_src",
            )
            check_rows = (
                _execute(
                    conn,
                    f"SELECT COUNT(*), COUNT_IF(season IS NULL OR season <> {_sql_str(season)}) "
                    f"FROM {stage_fqn}",
                    fetch=True,
                )
                or [(0, 0)]
            )
            stage_rows = int(check_rows[0][0] or 0)
            bad_season_rows = int(check_rows[0][1] or 0)
            if bad_season_rows > 0:
                _raise_task_error(
                    f"{full_table} season={season}: stage leaked {bad_season_rows} row(s) "
                    "with NULL or mismatched season"
                )

            prev_state_rows = int(
                (state_by_season.get(season) or {}).get("silver_row_count") or 0
            )
            prev_live_rows = max(live_counts.get(season, 0), prev_state_rows)
            if prev_live_rows > 0 and stage_rows < MIN_COMPLETENESS_RATIO * prev_live_rows:
                msg = (
                    f"{full_table} season={season}: completeness guard failed "
                    f"(stage_rows={stage_rows} < {MIN_COMPLETENESS_RATIO * 100:.0f}% "
                    f"of live_rows={prev_live_rows})"
                )
                if not allow_shrink:
                    _raise_task_error(msg + " — live partition left untouched")
                logger.warning("%s; proceeding because allow_shrink=True", msg)

            if not live_exists:
                _execute(
                    conn,
                    f"CREATE TABLE IF NOT EXISTS {full_table} "
                    "WITH (format = 'PARQUET', partitioning = ARRAY['season']) AS\n"
                    f"SELECT * FROM {stage_fqn} WHERE FALSE",
                )
                live_exists = True
            else:
                live_schema = _describe_table_schema(
                    conn,
                    SILVER_CATALOG,
                    SILVER_SCHEMA,
                    spec.table_name,
                    expected_partition_col="season",
                )
                stage_schema = _describe_table_schema(
                    conn, SILVER_CATALOG, SILVER_SCHEMA, stage_name
                )
                if live_schema != stage_schema:
                    _raise_task_error(
                        f"{full_table} season={season}: schema mismatch vs stage before DELETE "
                        f"(live={live_schema}, stage={stage_schema})"
                    )

            # Trino Iceberg runs DELETE + INSERT as two sequential commits;
            # state floor above preserves the completeness guard if INSERT fails and retries.
            _execute(
                conn,
                f"DELETE FROM {full_table} WHERE season = {_sql_str(season)}",
            )
            _execute(
                conn,
                f"INSERT INTO {full_table} SELECT * FROM {stage_fqn}",
            )
            _write_build_state_row(
                conn,
                table_name=spec.table_name,
                partition_key=season,
                control_run_id=control_run_id,
                scope_hash=scope_hash,
                max_ingested_at=max_ts,
                bronze_row_count=bronze_rows,
                bronze_batch_count=bronze_batches,
                watermark_hash=wm_hash,
                sql_sha256=sql_sha,
                silver_row_count=stage_rows,
                dag_run_id=dag_run_id,
            )
            rebuilt_counts[season] = stage_rows
            logger.info(
                "%s season=%s: rebuilt %d rows (prev_live=%d)",
                full_table,
                season,
                stage_rows,
                prev_live_rows,
            )
        except BaseException:
            caught_exc = True
            raise
        finally:
            if stage_created:
                _drop_stage_quietly(conn, stage_fqn, active_exc=caught_exc)

    return {
        "table": full_table,
        "status": "rebuilt",
        "rebuilt_seasons": list(dirty_seasons),
        "season_rows": rebuilt_counts,
        "pruned_seasons": vanished_seasons,
        "control_run_id": control_run_id,
    }


def _materialize_unpartitioned_table(
    conn: Any,
    spec: FBrefSilverTable,
    *,
    control_run_id: str,
    scope_hash: str,
    force_rebuild: bool,
    dag_run_id: str,
) -> Dict[str, Any]:
    full_table = f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}"
    sql_sha = template_sql_sha256(spec.sql_file)
    live_exists = _table_exists(conn, SILVER_CATALOG, SILVER_SCHEMA, spec.table_name)
    state_by_key = _read_build_state(conn, spec.table_name)
    wm_hash, max_ts, bronze_rows, bronze_batches = _fetch_unpartitioned_watermark(
        conn,
        spec,
        control_run_id=control_run_id,
        scope_hash=scope_hash,
    )

    if not should_rebuild_unpartitioned(
        live_exists=live_exists,
        state_by_key=state_by_key,
        bronze_watermark_hash=wm_hash,
        sql_sha256=sql_sha,
        force_rebuild=force_rebuild,
    ):
        logger.info("%s: skipped_unchanged", full_table)
        return {
            "table": full_table,
            "status": "skipped_unchanged",
            "rows": state_by_key[GLOBAL_PARTITION_KEY]["silver_row_count"],
            "control_run_id": control_run_id,
        }

    rendered_sql = render_fbref_silver_sql(
        spec.table_name, control_run_id=control_run_id
    )
    _execute(
        conn,
        f"CREATE OR REPLACE TABLE {full_table} WITH (format = 'PARQUET') AS\n"
        "SELECT *, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) "
        "AS _silver_created_at\n"
        f"FROM (\n{rendered_sql}\n) AS __fbref_src",
    )
    count_rows = _execute(conn, f"SELECT COUNT(*) FROM {full_table}", fetch=True) or [(0,)]
    silver_rows = int(count_rows[0][0] or 0)
    _write_build_state_row(
        conn,
        table_name=spec.table_name,
        partition_key=GLOBAL_PARTITION_KEY,
        control_run_id=control_run_id,
        scope_hash=scope_hash,
        max_ingested_at=max_ts,
        bronze_row_count=bronze_rows,
        bronze_batch_count=bronze_batches,
        watermark_hash=wm_hash,
        sql_sha256=sql_sha,
        silver_row_count=silver_rows,
        dag_run_id=dag_run_id,
    )
    logger.info("%s: rebuilt %d rows via CREATE OR REPLACE", full_table, silver_rows)
    return {
        "table": full_table,
        "status": "rebuilt",
        "rows": silver_rows,
        "control_run_id": control_run_id,
    }


def run_fbref_silver_transform(table_name: str, **context: Any) -> Dict[str, Any]:
    """Materialize one FBref Silver table using the hybrid Charter §8 strategy."""
    if table_name not in FBREF_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown FBref Silver table: {table_name!r}")
    spec = FBREF_SILVER_TABLES_BY_NAME[table_name]
    run_ctx = _resolve_run_context(context)
    params = context.get("params") or {}
    force_rebuild = _bool_param(params, "force_rebuild")
    allow_shrink = _bool_param(params, "allow_shrink")
    dag_run_id = _dag_run_id_from_context(context)

    conn = _open_trino_connection()
    try:
        _ensure_build_infrastructure(conn)
        if spec.partitioning:
            return _materialize_partitioned_table(
                conn,
                spec,
                control_run_id=run_ctx["control_run_id"],
                scope_hash=run_ctx["scope_hash"],
                season_slugs=run_ctx["season_slugs"],
                force_rebuild=force_rebuild,
                allow_shrink=allow_shrink,
                dag_run_id=dag_run_id,
            )
        return _materialize_unpartitioned_table(
            conn,
            spec,
            control_run_id=run_ctx["control_run_id"],
            scope_hash=run_ctx["scope_hash"],
            force_rebuild=force_rebuild,
            dag_run_id=dag_run_id,
        )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Bronze <-> Silver reconciliation & TRY_CAST failure audit
# ---------------------------------------------------------------------------


def _latest_batch_bronze_reconciliation_sql(
    *,
    bronze_table: str,
    control_run_id: str,
    where_sql: str,
    key_cols_sql: str,
    season_slugs: Sequence[str] = (),
) -> str:
    """Expected fenced key count for ``#2097`` latest-batch tables."""
    scope_cte = _target_scope_cte(control_run_id, season_slugs)
    season_filter = _bronze_season_filter("b", season_slugs)
    return f"""WITH
{scope_cte},
scoped AS (
    SELECT
        ts.source_competition_id,
        ts.source_season_id,
        COALESCE(b._batch_id, '') AS batch_key,
        b._ingested_at,
        {key_cols_sql}
    FROM iceberg.bronze.{bronze_table} b
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
    WHERE {where_sql}{season_filter}
),
latest_batch AS (
    SELECT source_competition_id, source_season_id, batch_key
    FROM (
        SELECT
            source_competition_id,
            source_season_id,
            batch_key,
            ROW_NUMBER() OVER (
                PARTITION BY source_competition_id, source_season_id
                ORDER BY MAX(_ingested_at) DESC, batch_key DESC
            ) AS batch_rn
        FROM scoped
        GROUP BY source_competition_id, source_season_id, batch_key
    ) t
    WHERE batch_rn = 1
),
distinct_keys AS (
    SELECT DISTINCT
        s.source_competition_id,
        s.source_season_id,
        __KEY_SELECT__
    FROM scoped s
    INNER JOIN latest_batch lb
      ON lb.source_competition_id = s.source_competition_id
     AND lb.source_season_id = s.source_season_id
     AND lb.batch_key = s.batch_key
)
SELECT
    (SELECT COUNT(*) FROM distinct_keys) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.{bronze_table}) AS raw_rows""".strip()


def build_bronze_reconciliation_sql(
    table_name: str,
    *,
    control_run_id: str,
    season_slugs: Optional[Sequence[str]] = None,
) -> str:
    """Build exact fenced Bronze expected-row & raw-row query for one Silver table."""
    if table_name not in FBREF_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown FBref Silver table: {table_name!r}")
    normalized_run_id = _normalize_control_run_id(control_run_id)
    slugs = _normalize_season_slugs(list(season_slugs) if season_slugs else ())
    spec = FBREF_SILVER_TABLES_BY_NAME[table_name]
    effective_slugs = slugs if spec.partitioning else ()

    if table_name == "fbref_competition_seasons":
        run_id_sql = _sql_str(normalized_run_id)
        return f"""WITH
{ _target_scope_cte(normalized_run_id) }
SELECT
    (SELECT COUNT(*) FROM target_scope) AS expected_rows,
    (
        SELECT COUNT(*)
        FROM iceberg.bronze.fbref_target_scope
        WHERE source = 'fbref' AND control_run_id = {run_id_sql}
    ) AS raw_rows""".strip()

    if table_name == "fbref_matches":
        return f"""WITH
{_target_scope_cte(normalized_run_id, effective_slugs)},
{_match_spine_cte(effective_slugs)}
SELECT
    (SELECT COUNT(*) FROM match_spine) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.fbref_match_team_stats) AS raw_rows""".strip()

    if table_name == "fbref_match_teams":
        return f"""WITH
{_target_scope_cte(normalized_run_id, effective_slugs)},
{_match_spine_cte(effective_slugs)}
SELECT
    (SELECT COUNT(*) * 2 FROM match_spine) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.fbref_match_team_stats) AS raw_rows""".strip()

    if table_name == "fbref_match_lineups":
        filter_sql = _bronze_season_filter("b", effective_slugs)
        return f"""WITH
{_target_scope_cte(normalized_run_id, effective_slugs)},
{_match_spine_cte(effective_slugs)},
distinct_keys AS (
    SELECT DISTINCT
        sp.source_competition_id,
        sp.source_season_id,
        sp.match_id,
        TRIM(b.team) AS team,
        COALESCE(NULLIF(TRIM(b.player_id), ''), 'name:' || TRIM(b.player)) AS player_key
    FROM iceberg.bronze.fbref_lineups b
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
    INNER JOIN match_spine sp
      ON sp.source_competition_id = ts.source_competition_id
     AND sp.source_season_id = ts.source_season_id
     AND sp.match_id = NULLIF(TRIM(b.match_id), '')
    WHERE NULLIF(TRIM(b.team), '') IS NOT NULL
      AND NULLIF(TRIM(b.player), '') IS NOT NULL{filter_sql}
)
SELECT
    (SELECT COUNT(*) FROM distinct_keys) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.fbref_lineups) AS raw_rows""".strip()

    if table_name in ("fbref_match_player_stats", "fbref_match_keeper_stats"):
        bronze_table = spec.bronze_sources[0]
        filter_sql = _bronze_season_filter("b", effective_slugs)
        return f"""WITH
{_target_scope_cte(normalized_run_id, effective_slugs)},
{_match_spine_cte(effective_slugs)},
distinct_keys AS (
    SELECT DISTINCT
        sp.source_competition_id,
        sp.source_season_id,
        sp.match_id,
        LOWER(TRIM(b.team_side)) AS team_side,
        COALESCE(NULLIF(TRIM(b.player_id), ''), 'name:' || TRIM(b.player)) AS player_key
    FROM iceberg.bronze.{bronze_table} b
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
    INNER JOIN match_spine sp
      ON sp.source_competition_id = ts.source_competition_id
     AND sp.source_season_id = ts.source_season_id
     AND sp.match_id = NULLIF(TRIM(b.match_id), '')
    WHERE NULLIF(TRIM(b.team_side), '') IS NOT NULL
      AND NULLIF(TRIM(b.player), '') IS NOT NULL{filter_sql}
)
SELECT
    (SELECT COUNT(*) FROM distinct_keys) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.{bronze_table}) AS raw_rows""".strip()

    if table_name == "fbref_match_events":
        filter_sql = _bronze_season_filter("b", effective_slugs)
        return f"""WITH
{_target_scope_cte(normalized_run_id, effective_slugs)},
{_match_spine_cte(effective_slugs)},
scoped_events AS (
    SELECT
        sp.source_competition_id,
        sp.source_season_id,
        sp.match_id,
        NULLIF(TRIM(b.event_type), '') AS event_type,
        COALESCE(b._batch_id, '') AS batch_key,
        b._ingested_at
    FROM iceberg.bronze.fbref_match_events b
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
    INNER JOIN match_spine sp
      ON sp.source_competition_id = ts.source_competition_id
     AND sp.source_season_id = ts.source_season_id
     AND sp.match_id = NULLIF(TRIM(b.match_id), '')
    WHERE 1 = 1{filter_sql}
),
latest_batch AS (
    SELECT source_competition_id, source_season_id, match_id, batch_key
    FROM (
        SELECT
            source_competition_id,
            source_season_id,
            match_id,
            batch_key,
            ROW_NUMBER() OVER (
                PARTITION BY source_competition_id, source_season_id, match_id
                ORDER BY MAX(_ingested_at) DESC, batch_key DESC
            ) AS batch_rn
        FROM scoped_events
        GROUP BY source_competition_id, source_season_id, match_id, batch_key
    ) t
    WHERE batch_rn = 1
),
parsed_events AS (
    SELECT e.source_competition_id, e.source_season_id, e.match_id
    FROM scoped_events e
    INNER JOIN latest_batch lb
      ON lb.source_competition_id = e.source_competition_id
     AND lb.source_season_id = e.source_season_id
     AND lb.match_id = e.match_id
     AND lb.batch_key = e.batch_key
    WHERE e.event_type IS NOT NULL
)
SELECT
    (SELECT COUNT(*) FROM parsed_events) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.fbref_match_events) AS raw_rows""".strip()

    if table_name == "fbref_schedule":
        filter_sql = _bronze_season_filter("b", effective_slugs)
        return f"""WITH
{_target_scope_cte(normalized_run_id, effective_slugs)},
scoped_schedule AS (
    SELECT
        ts.source_competition_id,
        ts.source_season_id,
        COALESCE(b._batch_id, '') AS batch_key,
        b._ingested_at,
        b.match_url,
        b.date,
        b.time,
        b.home,
        b.away,
        b.wk,
        b.round
    FROM iceberg.bronze.fbref_schedule b
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
    WHERE 1 = 1{filter_sql}
),
latest_batch AS (
    SELECT source_competition_id, source_season_id, batch_key
    FROM (
        SELECT
            source_competition_id,
            source_season_id,
            batch_key,
            ROW_NUMBER() OVER (
                PARTITION BY source_competition_id, source_season_id
                ORDER BY MAX(_ingested_at) DESC, batch_key DESC
            ) AS batch_rn
        FROM scoped_schedule
        GROUP BY source_competition_id, source_season_id, batch_key
    ) t
    WHERE batch_rn = 1
),
keyed AS (
    SELECT
        s.*,
        NULLIF(REGEXP_EXTRACT(COALESCE(s.match_url, ''), '/matches/([a-f0-9]{{8}})/', 1), '') AS match_id
    FROM scoped_schedule s
    INNER JOIN latest_batch lb
      ON lb.source_competition_id = s.source_competition_id
     AND lb.source_season_id = s.source_season_id
     AND lb.batch_key = s.batch_key
),
distinct_keys AS (
    SELECT DISTINCT
        k.source_competition_id,
        k.source_season_id,
        COALESCE(
            k.match_id,
            CONCAT_WS(
                '|',
                COALESCE(TRIM(k.date), ''),
                COALESCE(TRIM(k.time), ''),
                COALESCE(TRIM(k.home), ''),
                COALESCE(TRIM(k.away), ''),
                COALESCE(TRIM(k.wk), ''),
                COALESCE(TRIM(k.round), '')
            )
        ) AS schedule_row_key
    FROM keyed k
    WHERE k.match_id IS NOT NULL
       OR NULLIF(TRIM(k.home), '') IS NOT NULL
       OR NULLIF(TRIM(k.away), '') IS NOT NULL
)
SELECT
    (SELECT COUNT(*) FROM distinct_keys) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.fbref_schedule) AS raw_rows""".strip()

    if table_name == "fbref_standings":
        sql = _latest_batch_bronze_reconciliation_sql(
            bronze_table="fbref_standings",
            control_run_id=normalized_run_id,
            where_sql=(
                "NULLIF(TRIM(b.source_table_id), '') IS NOT NULL "
                "AND NULLIF(TRIM(b.team), '') IS NOT NULL "
                "AND b.source_row_index IS NOT NULL "
                "AND NULLIF(TRIM(b.source_target_id), '') IS NOT NULL"
            ),
            key_cols_sql=(
                "TRIM(b.source_table_id) AS source_table_id,\n"
                "        COALESCE(TRIM(b.source_table_caption), '') AS table_caption_key,\n"
                "        COALESCE(NULLIF(TRIM(b.team_id), ''), 'name:' || TRIM(b.team)) AS team_key"
            ),
        )
        return sql.replace(
            "__KEY_SELECT__",
            "s.source_table_id, s.table_caption_key, s.team_key",
        )

    if table_name == "fbref_squad_rosters":
        return f"""WITH
{_target_scope_cte(normalized_run_id)},
eligible_male_squads AS (
    SELECT DISTINCT NULLIF(TRIM(r.squad_id), '') AS squad_id
    FROM iceberg.bronze.fbref_squad_roster r
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(r.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(r.source_season_id), '')
    WHERE NULLIF(TRIM(r.squad_id), '') IS NOT NULL
    UNION
    SELECT DISTINCT NULLIF(TRIM(st.team_id), '') AS squad_id
    FROM iceberg.bronze.fbref_standings st
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(st.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(st.source_season_id), '')
    WHERE NULLIF(TRIM(st.team_id), '') IS NOT NULL
    UNION
    SELECT DISTINCT NULLIF(TRIM(t.team_id), '') AS squad_id
    FROM iceberg.bronze.fbref_team_stats t
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(t.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(t.source_season_id), '')
    WHERE NULLIF(TRIM(t.team_id), '') IS NOT NULL
    UNION
    SELECT DISTINCT NULLIF(TRIM(m.home_team_id), '') AS squad_id
    FROM iceberg.bronze.fbref_match_meta m
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(m.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(m.source_season_id), '')
    WHERE NULLIF(TRIM(m.home_team_id), '') IS NOT NULL
    UNION
    SELECT DISTINCT NULLIF(TRIM(m.away_team_id), '') AS squad_id
    FROM iceberg.bronze.fbref_match_meta m
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(m.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(m.source_season_id), '')
    WHERE NULLIF(TRIM(m.away_team_id), '') IS NOT NULL
),
scoped AS (
    SELECT
        TRIM(b.squad_id) AS squad_id,
        ts.source_season_id,
        ts.source_competition_id AS competition_scope,
        TRIM(b.source_table_id) AS source_table_id,
        COALESCE(NULLIF(TRIM(b.player_id), ''), 'name:' || TRIM(b.player)) AS player_key
    FROM iceberg.bronze.fbref_squad_roster b
    INNER JOIN target_scope ts
      ON ts.source_competition_id = NULLIF(TRIM(b.source_competition_id), '')
     AND ts.source_season_id = NULLIF(TRIM(b.source_season_id), '')
    WHERE NULLIF(TRIM(b.source_competition_id), '') IS NOT NULL
      AND NULLIF(TRIM(b.squad_id), '') IS NOT NULL
      AND NULLIF(TRIM(b.source_table_id), '') IS NOT NULL
      AND NULLIF(TRIM(b.source_target_id), '') IS NOT NULL
      AND b.source_row_index IS NOT NULL
      AND NULLIF(TRIM(b.player), '') IS NOT NULL
    UNION
    SELECT
        TRIM(b.squad_id) AS squad_id,
        NULLIF(TRIM(b.source_season_id), '') AS source_season_id,
        'combined' AS competition_scope,
        TRIM(b.source_table_id) AS source_table_id,
        COALESCE(NULLIF(TRIM(b.player_id), ''), 'name:' || TRIM(b.player)) AS player_key
    FROM iceberg.bronze.fbref_squad_roster b
    INNER JOIN eligible_male_squads ems
      ON ems.squad_id = NULLIF(TRIM(b.squad_id), '')
    WHERE NULLIF(TRIM(b.source_competition_id), '') IS NULL
      AND NULLIF(TRIM(b.source_season_id), '') IS NOT NULL
      AND NULLIF(TRIM(b.squad_id), '') IS NOT NULL
      AND NULLIF(TRIM(b.source_table_id), '') IS NOT NULL
      AND NULLIF(TRIM(b.source_target_id), '') IS NOT NULL
      AND b.source_row_index IS NOT NULL
      AND NULLIF(TRIM(b.player), '') IS NOT NULL
)
SELECT
    (SELECT COUNT(*) FROM scoped) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.fbref_squad_roster) AS raw_rows""".strip()

    if table_name.startswith("fbref_player_season_") or table_name == "fbref_keeper_season_stats":
        sql = _latest_batch_bronze_reconciliation_sql(
            bronze_table=spec.bronze_sources[0],
            control_run_id=normalized_run_id,
            where_sql=(
                "NULLIF(TRIM(b.player), '') IS NOT NULL "
                "AND NULLIF(TRIM(b.squad), '') IS NOT NULL"
            ),
            key_cols_sql=(
                "COALESCE(NULLIF(TRIM(b.player_id), ''), 'name:' || TRIM(b.player)) AS player_key,\n"
                "        TRIM(b.squad) AS squad"
            ),
        )
        return sql.replace("__KEY_SELECT__", "s.player_key, s.squad")

    if table_name.startswith("fbref_team_season_"):
        sql = _latest_batch_bronze_reconciliation_sql(
            bronze_table=spec.bronze_sources[0],
            control_run_id=normalized_run_id,
            where_sql="NULLIF(TRIM(b.squad), '') IS NOT NULL",
            key_cols_sql=(
                "COALESCE(NULLIF(TRIM(b.team_id), ''), 'name:' || TRIM(b.squad)) AS team_key"
            ),
        )
        return sql.replace("__KEY_SELECT__", "s.team_key")

    raise AssertionError(f"Unhandled table in Bronze reconciliation: {table_name}")


def _distinct_key_expr(natural_key: Sequence[str]) -> str:
    if len(natural_key) == 1:
        return f"COUNT(DISTINCT {natural_key[0]})"
    return f"COUNT(DISTINCT ROW({', '.join(natural_key)}))"


def _null_key_or_ts_expr(natural_key: Sequence[str]) -> str:
    checks = " OR ".join(f"{col} IS NULL" for col in natural_key)
    return (
        f"COALESCE(SUM(CASE WHEN {checks} OR _silver_created_at IS NULL "
        "THEN 1 ELSE 0 END), 0)"
    )


def build_silver_reconciliation_sql(
    *, season_slugs: Optional[Sequence[str]] = None
) -> str:
    """Build one ``UNION ALL`` query auditing row counts, PK uniqueness, and nulls."""
    slugs = _normalize_season_slugs(list(season_slugs) if season_slugs else ())
    branches = []
    for spec in FBREF_SILVER_TABLES:
        _validate_identifier(spec.table_name, "table")
        for col in spec.natural_key:
            _validate_identifier(col, "column")
        distinct_expr = _distinct_key_expr(spec.natural_key)
        null_expr = _null_key_or_ts_expr(spec.natural_key)
        where_clause = (
            f"\nWHERE season IN ({_sql_in(slugs)})"
            if spec.partitioning and slugs
            else ""
        )
        branches.append(
            f"SELECT\n"
            f"    {_sql_str(spec.table_name)} AS table_name,\n"
            f"    COUNT(*) AS silver_rows,\n"
            f"    {distinct_expr} AS distinct_key_rows,\n"
            f"    {null_expr} AS null_key_or_ts_rows\n"
            f"FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}{where_clause}"
        )
    return "\nUNION ALL\n".join(branches)


def build_try_cast_audit_sql(
    *, season_slugs: Optional[Sequence[str]] = None
) -> str:
    """Build one ``UNION ALL`` query auditing failed ``TRY_CAST`` vs ``*_raw`` twins."""
    slugs = _normalize_season_slugs(list(season_slugs) if season_slugs else ())
    branches = []
    for spec in FBREF_SILVER_TABLES:
        if not spec.try_cast_checks:
            continue
        _validate_identifier(spec.table_name, "table")
        where_clause = (
            f"\nWHERE season IN ({_sql_in(slugs)})"
            if spec.partitioning and slugs
            else ""
        )
        for chk in spec.try_cast_checks:
            _validate_identifier(chk.raw_col, "raw column")
            _validate_identifier(chk.typed_col, "typed column")
            branches.append(
                f"SELECT\n"
                f"    {_sql_str(spec.table_name)} AS table_name,\n"
                f"    {_sql_str(chk.raw_col)} AS raw_col,\n"
                f"    {_sql_str(chk.typed_col)} AS typed_col,\n"
                f"    COALESCE(SUM(CASE WHEN NULLIF(TRIM({chk.raw_col}), '') IS NOT NULL "
                f"THEN 1 ELSE 0 END), 0) AS nonempty_raw_rows,\n"
                f"    COALESCE(SUM(CASE WHEN NULLIF(TRIM({chk.raw_col}), '') IS NOT NULL "
                f"AND {chk.typed_col} IS NULL THEN 1 ELSE 0 END), 0) AS failed_cast_rows\n"
                f"FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}{where_clause}"
            )
    return "\nUNION ALL\n".join(branches)


def reconcile_fbref_silver_with_bronze(**context: Any) -> Dict[str, Any]:
    """Verify 100% Silver/Bronze key parity, uniqueness, non-nulls, and TRY_CAST health."""
    run_ctx = _resolve_run_context(context)
    control_run_id = run_ctx["control_run_id"]
    season_slugs = run_ctx["season_slugs"]

    silver_sql = build_silver_reconciliation_sql(season_slugs=season_slugs)
    try_cast_sql = build_try_cast_audit_sql(season_slugs=season_slugs)

    bronze_map: Dict[str, Tuple[int, int]] = {}
    conn = _open_trino_connection()
    try:
        for spec in FBREF_SILVER_TABLES:
            b_sql = build_bronze_reconciliation_sql(
                spec.table_name,
                control_run_id=control_run_id,
                season_slugs=season_slugs,
            )
            b_rows = _execute(conn, b_sql, fetch=True) or []
            if len(b_rows) != 1:
                raise RuntimeError(
                    f"{spec.table_name}: bronze reconciliation returned {len(b_rows)} rows"
                )
            bronze_map[spec.table_name] = (
                int(b_rows[0][0] or 0),
                int(b_rows[0][1] or 0),
            )
        silver_rows = _execute(conn, silver_sql, fetch=True) or []
        try_cast_rows = (
            _execute(conn, try_cast_sql, fetch=True) or [] if try_cast_sql else []
        )
    finally:
        conn.close()

    expected_tables = tuple(spec.table_name for spec in FBREF_SILVER_TABLES)
    problems: List[str] = []
    silver_map: Dict[str, Tuple[int, int, int]] = {}
    for row in silver_rows:
        name = str(row[0])
        if name in silver_map:
            problems.append(f"{name}: duplicate row in silver reconciliation result")
        silver_map[name] = (
            int(row[1] or 0),
            int(row[2] or 0),
            int(row[3] or 0),
        )

    unexpected_silver = sorted(set(silver_map) - set(expected_tables))
    if unexpected_silver:
        problems.append(f"unexpected silver tables: {unexpected_silver}")

    report: Dict[str, Dict[str, int]] = {}
    for spec in FBREF_SILVER_TABLES:
        table_name = spec.table_name
        if table_name not in bronze_map:
            problems.append(f"{table_name}: missing from bronze reconciliation result")
            continue
        if table_name not in silver_map:
            problems.append(f"{table_name}: missing from silver reconciliation result")
            continue

        expected_bronze, raw_bronze = bronze_map[table_name]
        silver_count, distinct_keys, null_keys_or_ts = silver_map[table_name]
        report[table_name] = {
            "silver_rows": silver_count,
            "expected_bronze_rows": expected_bronze,
            "raw_bronze_rows": raw_bronze,
            "distinct_key_rows": distinct_keys,
            "null_key_or_ts_rows": null_keys_or_ts,
        }

        if raw_bronze != expected_bronze:
            logger.info(
                "FBref Silver reconcile %s: raw_bronze=%d vs expected_bronze=%d "
                "(delta=%d from fencing/dedup)",
                table_name,
                raw_bronze,
                expected_bronze,
                raw_bronze - expected_bronze,
            )

        if (spec.is_anchor or not season_slugs) and silver_count <= 0:
            problems.append(f"{table_name}: silver has 0 rows (expected > 0)")
        if silver_count != expected_bronze:
            problems.append(
                f"{table_name}: silver_rows={silver_count} != "
                f"expected_bronze_rows={expected_bronze} (raw_bronze={raw_bronze})"
            )
        if distinct_keys != silver_count:
            problems.append(
                f"{table_name}: duplicate natural keys detected "
                f"(silver_rows={silver_count}, distinct_key_rows={distinct_keys})"
            )
        if null_keys_or_ts > 0:
            problems.append(
                f"{table_name}: {null_keys_or_ts} row(s) with NULL natural key or _silver_created_at"
            )

    try_cast_thresholds: Dict[Tuple[str, str, str], float] = {
        (spec.table_name, chk.raw_col, chk.typed_col): chk.max_failure_rate
        for spec in FBREF_SILVER_TABLES
        for chk in spec.try_cast_checks
    }
    try_cast_report: List[Dict[str, Any]] = []
    for table_name, raw_col, typed_col, nonempty_raw, failed_cast in try_cast_rows:
        t_name = str(table_name)
        r_col = str(raw_col)
        t_col = str(typed_col)
        nonempty = int(nonempty_raw or 0)
        failed = int(failed_cast or 0)
        rate = (failed / nonempty) if nonempty > 0 else 0.0
        try_cast_report.append(
            {
                "table_name": t_name,
                "raw_col": r_col,
                "typed_col": t_col,
                "nonempty_raw_rows": nonempty,
                "failed_cast_rows": failed,
                "failure_rate": round(rate, 6),
            }
        )
        if failed > 0:
            logger.warning(
                "FBref Silver TRY_CAST %s.%s -> %s: failed=%d / nonempty=%d (%.2f%%)",
                t_name,
                r_col,
                t_col,
                failed,
                nonempty,
                rate * 100.0,
            )
        threshold = try_cast_thresholds.get((t_name, r_col, t_col), 0.05)
        if nonempty >= MIN_TRY_CAST_SAMPLE and rate > threshold:
            problems.append(
                f"{t_name}.{r_col}->{t_col}: TRY_CAST failure rate {rate:.2%} "
                f"({failed}/{nonempty}) exceeds {threshold:.2%}"
            )

    logger.info("FBref Silver reconciliation summary: %s", report)
    if problems:
        _raise_task_error(
            "FBref Silver reconciliation failed: " + "; ".join(problems)
        )

    return {
        "status": "success",
        "control_run_id": control_run_id,
        "season_slugs": list(season_slugs),
        "tables": report,
        "try_cast": try_cast_report,
    }


# ---------------------------------------------------------------------------
# Match revision_log: diff score/date against previous reconciled snapshot
# ---------------------------------------------------------------------------


def match_snapshot_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS {MATCH_SNAPSHOT_TABLE} (
    source_competition_id VARCHAR,
    source_season_id VARCHAR,
    match_id VARCHAR,
    season VARCHAR,
    match_date DATE,
    home_goals INTEGER,
    away_goals INTEGER,
    score_raw VARCHAR,
    is_completed BOOLEAN,
    control_run_id VARCHAR,
    snapshot_dag_run_id VARCHAR,
    snapshotted_at TIMESTAMP(6) WITH TIME ZONE
) WITH (format = 'PARQUET')""".strip()


def match_revision_log_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS {MATCH_REVISION_LOG_TABLE} (
    dag_run_id VARCHAR,
    control_run_id VARCHAR,
    source_competition_id VARCHAR,
    source_season_id VARCHAR,
    match_id VARCHAR,
    season VARCHAR,
    change_kind VARCHAR,
    prev_match_date DATE,
    new_match_date DATE,
    prev_home_goals INTEGER,
    new_home_goals INTEGER,
    prev_away_goals INTEGER,
    new_away_goals INTEGER,
    prev_score_raw VARCHAR,
    new_score_raw VARCHAR,
    recorded_at TIMESTAMP(6) WITH TIME ZONE
) WITH (format = 'PARQUET')""".strip()


def build_revision_log_insert_sql(
    *,
    dag_run_id: str,
    control_run_id: str,
    season_slugs: Sequence[str] = (),
) -> str:
    where_season = (
        f"\n  AND cur.season IN ({_sql_in(season_slugs)})" if season_slugs else ""
    )
    return f"""INSERT INTO {MATCH_REVISION_LOG_TABLE} (
    dag_run_id,
    control_run_id,
    source_competition_id,
    source_season_id,
    match_id,
    season,
    change_kind,
    prev_match_date,
    new_match_date,
    prev_home_goals,
    new_home_goals,
    prev_away_goals,
    new_away_goals,
    prev_score_raw,
    new_score_raw,
    recorded_at
)
SELECT
    {_sql_str(dag_run_id)} AS dag_run_id,
    {_sql_str(control_run_id)} AS control_run_id,
    cur.source_competition_id,
    cur.source_season_id,
    cur.match_id,
    cur.season,
    CASE
        WHEN (cur.match_date IS DISTINCT FROM prev.match_date)
         AND (
             cur.home_goals IS DISTINCT FROM prev.home_goals
             OR cur.away_goals IS DISTINCT FROM prev.away_goals
             OR cur.score_raw IS DISTINCT FROM prev.score_raw
         ) THEN 'date_and_score_changed'
        WHEN cur.match_date IS DISTINCT FROM prev.match_date THEN 'date_changed'
        ELSE 'score_changed'
    END AS change_kind,
    prev.match_date AS prev_match_date,
    cur.match_date AS new_match_date,
    prev.home_goals AS prev_home_goals,
    cur.home_goals AS new_home_goals,
    prev.away_goals AS prev_away_goals,
    cur.away_goals AS new_away_goals,
    prev.score_raw AS prev_score_raw,
    cur.score_raw AS new_score_raw,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) AS recorded_at
FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.fbref_matches cur
INNER JOIN {MATCH_SNAPSHOT_TABLE} prev
  ON prev.source_competition_id = cur.source_competition_id
 AND prev.source_season_id = cur.source_season_id
 AND prev.match_id = cur.match_id
WHERE (
    cur.match_date IS DISTINCT FROM prev.match_date
    OR cur.home_goals IS DISTINCT FROM prev.home_goals
    OR cur.away_goals IS DISTINCT FROM prev.away_goals
    OR cur.score_raw IS DISTINCT FROM prev.score_raw
){where_season}""".strip()


def record_fbref_revision_log(**context: Any) -> Dict[str, Any]:
    """Record match date/score revisions vs previous reconciled snapshot, then refresh it."""
    run_ctx = _resolve_run_context(context)
    control_run_id = run_ctx["control_run_id"]
    season_slugs = run_ctx["season_slugs"]
    dag_run_id = _dag_run_id_from_context(context)
    snapshot_stage_table = f"{MATCH_SNAPSHOT_TABLE}__stage"

    conn = _open_trino_connection()
    try:
        _execute(conn, f"CREATE SCHEMA IF NOT EXISTS {SILVER_CATALOG}.{OPS_SCHEMA}")
        _execute(conn, match_snapshot_ddl())
        _execute(conn, match_revision_log_ddl())

        season_scope_filter = (
            f" AND season IN ({_sql_in(season_slugs)})" if season_slugs else ""
        )
        already_rows = (
            _execute(
                conn,
                f"SELECT COUNT(*) FROM {MATCH_SNAPSHOT_TABLE} "
                f"WHERE snapshot_dag_run_id = {_sql_str(dag_run_id)}"
                f"{season_scope_filter}",
                fetch=True,
            )
            or [(0,)]
        )
        already_snapshotted = int(already_rows[0][0] or 0) > 0

        if already_snapshotted:
            logger.info(
                "FBref Silver revision_log: snapshot already advanced for dag_run_id=%s; "
                "preserving Attempt 1 revision rows",
                dag_run_id,
            )
        else:
            # Snapshot has not advanced for this dag_run_id yet, so cleaning partial
            # revision rows from an aborted prior attempt and re-diffing is deterministic.
            _execute(
                conn,
                f"DELETE FROM {MATCH_REVISION_LOG_TABLE} "
                f"WHERE dag_run_id = {_sql_str(dag_run_id)}",
            )
            _execute(
                conn,
                build_revision_log_insert_sql(
                    dag_run_id=dag_run_id,
                    control_run_id=control_run_id,
                    season_slugs=season_slugs,
                ),
            )

            snap_select = (
                f"SELECT source_competition_id, source_season_id, match_id, season, "
                f"match_date, home_goals, away_goals, score_raw, is_completed, "
                f"{_sql_str(control_run_id)} AS control_run_id, "
                f"{_sql_str(dag_run_id)} AS snapshot_dag_run_id, "
                f"CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) AS snapshotted_at "
                f"FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.fbref_matches"
            )
            if season_slugs:
                stage_created = False
                caught_exc = False
                _execute(conn, f"DROP TABLE IF EXISTS {snapshot_stage_table}")
                try:
                    stage_created = True
                    _execute(
                        conn,
                        f"CREATE TABLE {snapshot_stage_table} WITH (format = 'PARQUET') AS\n"
                        f"SELECT source_competition_id, source_season_id, match_id, season, "
                        f"match_date, home_goals, away_goals, score_raw, is_completed, "
                        f"control_run_id, snapshot_dag_run_id, snapshotted_at\n"
                        f"FROM {MATCH_SNAPSHOT_TABLE}\n"
                        f"WHERE season NOT IN ({_sql_in(season_slugs)})\n"
                        f"UNION ALL\n"
                        f"{snap_select}\n"
                        f"WHERE season IN ({_sql_in(season_slugs)})",
                    )
                    _execute(
                        conn,
                        f"CREATE OR REPLACE TABLE {MATCH_SNAPSHOT_TABLE} "
                        f"WITH (format = 'PARQUET') AS\n"
                        f"SELECT * FROM {snapshot_stage_table}",
                    )
                except BaseException:
                    caught_exc = True
                    raise
                finally:
                    if stage_created:
                        _drop_stage_quietly(
                            conn, snapshot_stage_table, active_exc=caught_exc
                        )
            else:
                _execute(
                    conn,
                    f"CREATE OR REPLACE TABLE {MATCH_SNAPSHOT_TABLE} "
                    f"WITH (format = 'PARQUET') AS\n{snap_select}",
                )

        rev_rows = (
            _execute(
                conn,
                f"SELECT COUNT(*) FROM {MATCH_REVISION_LOG_TABLE} "
                f"WHERE dag_run_id = {_sql_str(dag_run_id)}",
                fetch=True,
            )
            or [(0,)]
        )
        revisions_logged = int(rev_rows[0][0] or 0)
        snap_rows = (
            _execute(conn, f"SELECT COUNT(*) FROM {MATCH_SNAPSHOT_TABLE}", fetch=True)
            or [(0,)]
        )
        snapshot_rows = int(snap_rows[0][0] or 0)
    finally:
        conn.close()

    logger.info(
        "FBref Silver revision_log: dag_run_id=%s control_run_id=%s "
        "revisions_logged=%d snapshot_rows=%d season_slugs=%s",
        dag_run_id,
        control_run_id,
        revisions_logged,
        snapshot_rows,
        list(season_slugs),
    )
    return {
        "status": "success",
        "dag_run_id": dag_run_id,
        "control_run_id": control_run_id,
        "revisions_logged": revisions_logged,
        "snapshot_rows": snapshot_rows,
        "season_slugs": list(season_slugs),
    }
