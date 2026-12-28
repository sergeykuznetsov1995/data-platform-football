"""Incremental ESPN Silver runner, dirty-partition detection, and DQ reconciliation (#2706, epic #2702).

Kept free of top-level ``airflow``, ``scrapers``, ``trino``, and ``utils.silver_tasks``
imports so standalone unit tests and offline checks run cleanly.

All Trino queries authenticate strictly as ``src_espn`` using
``TRINO_SRC_ESPN_PASSWORD`` (fail-closed if missing, empty, or authenticated as
any other principal).
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[2]

ESPN_TRINO_USER = "src_espn"
ESPN_TRINO_PASSWORD_ENV = "TRINO_SRC_ESPN_PASSWORD"
ESPN_TRINO_SOURCE = "espn:silver"

SILVER_CATALOG = "iceberg"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze"
OPS_SCHEMA = "ops"
BUILD_STATE_TABLE = "iceberg.ops.espn_silver_build_state"

DEFAULT_MAX_PARTITIONS_PER_BATCH = 20
MAX_PARTITIONS_PER_BATCH_CAP = 50
RECONCILE_DEEP_PARTITIONS_PER_BATCH = 2
MIN_COMPLETENESS_RATIO = 0.95
PCT_TOLERANCE = 1e-3

# Bounded session properties for the ``sources.src_espn`` Trino resource group
# (40% soft memory limit on the coordinator query budget -> 2GB writer cap).
ESPN_TRINO_SESSION_PROPERTIES: Dict[str, str] = {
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
_COMPETITION_SLUG_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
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
class EspnSilverTable:
    """Declarative specification of one Charter §8 ESPN Silver table."""

    task_id: str
    sql_file: str
    table_name: str
    natural_key: Tuple[str, ...]
    partition_columns: Tuple[str, ...]
    bronze_source: str
    fencing: str
    is_anchor: bool = False


# Ordered specification of all 7 ESPN Silver core tables
# (configs/medallion/espn_silver/core_schema.yaml).
ESPN_SILVER_TABLES: Tuple[EspnSilverTable, ...] = (
    EspnSilverTable(
        task_id="matches",
        sql_file="dags/sql/silver/espn_matches.sql",
        table_name="espn_matches",
        natural_key=("competition_slug", "season_year", "event_id"),
        partition_columns=("competition_slug", "season_year"),
        bronze_source="espn_match",
        fencing="none",
        is_anchor=True,
    ),
    EspnSilverTable(
        task_id="match_teams",
        sql_file="dags/sql/silver/espn_match_teams.sql",
        table_name="espn_match_teams",
        natural_key=("competition_slug", "season_year", "event_id", "team_id"),
        partition_columns=("competition_slug", "season_year"),
        bronze_source="espn_team_stats",
        fencing="match_exists",
    ),
    EspnSilverTable(
        task_id="match_lineups",
        sql_file="dags/sql/silver/espn_match_lineups.sql",
        table_name="espn_match_lineups",
        natural_key=(
            "competition_slug",
            "season_year",
            "event_id",
            "team_id",
            "athlete_id",
        ),
        partition_columns=("competition_slug", "season_year"),
        bronze_source="espn_match_lineup",
        fencing="match_exists",
    ),
    EspnSilverTable(
        task_id="match_events",
        sql_file="dags/sql/silver/espn_match_events.sql",
        table_name="espn_match_events",
        natural_key=("competition_slug", "season_year", "event_id", "kind", "event_key"),
        partition_columns=("competition_slug", "season_year"),
        bronze_source="espn_match_events",
        fencing="match_exists",
    ),
    EspnSilverTable(
        task_id="match_plays",
        sql_file="dags/sql/silver/espn_match_plays.sql",
        table_name="espn_match_plays",
        natural_key=("competition_slug", "season_year", "event_id", "play_id"),
        partition_columns=("competition_slug", "season_year"),
        bronze_source="espn_plays",
        fencing="deep_stage1",
    ),
    EspnSilverTable(
        task_id="match_team_deep_stats",
        sql_file="dags/sql/silver/espn_match_team_deep_stats.sql",
        table_name="espn_match_team_deep_stats",
        natural_key=(
            "competition_slug",
            "season_year",
            "event_id",
            "team_id",
            "stat_category",
            "stat_name",
        ),
        partition_columns=("competition_slug", "season_year"),
        bronze_source="espn_team_stats",
        fencing="deep_stage1_eav",
    ),
    EspnSilverTable(
        task_id="match_player_deep_stats",
        sql_file="dags/sql/silver/espn_match_player_deep_stats.sql",
        table_name="espn_match_player_deep_stats",
        natural_key=(
            "competition_slug",
            "season_year",
            "event_id",
            "team_id",
            "athlete_id",
            "stat_category",
            "stat_name",
        ),
        partition_columns=("competition_slug", "season_year"),
        bronze_source="espn_match_lineup",
        fencing="deep_stage2_eav",
    ),
)

ESPN_SILVER_TABLES_BY_NAME: Dict[str, EspnSilverTable] = {
    spec.table_name: spec for spec in ESPN_SILVER_TABLES
}

PartitionKey = Tuple[str, int]


@dataclass(frozen=True)
class PartitionWatermark:
    """Partition-level row count and ``MAX(_ingested_at)`` watermark."""

    row_count: int
    max_ingested_at: Optional[str]


@dataclass(frozen=True)
class DirtyPartitionPlan:
    """Dirty-partition diff for one ESPN Silver table."""

    table_name: str
    sql_sha256: str
    live_exists: bool
    dirty_partitions: Tuple[PartitionKey, ...]
    vanished_partitions: Tuple[PartitionKey, ...]
    bronze_slice: Mapping[PartitionKey, PartitionWatermark]
    silver_slice: Mapping[PartitionKey, PartitionWatermark]


# ---------------------------------------------------------------------------
# Fail-closed credentials, validators, and Trino connection helpers
# ---------------------------------------------------------------------------


def espn_silver_password() -> str:
    """Return the dedicated ``src_espn`` Trino password or fail closed."""
    password = os.environ.get(ESPN_TRINO_PASSWORD_ENV)
    if not password or not str(password).strip():
        raise RuntimeError(
            f"ESPN Silver requires a non-empty {ESPN_TRINO_PASSWORD_ENV}"
        )
    return str(password)


def _validate_identifier(name: str, context: str = "identifier") -> str:
    """Validate a SQL identifier strictly to prevent injection."""
    if not isinstance(name, str) or not name:
        raise ValueError(f"SQL {context} must be a non-empty string, got {name!r}")
    if len(name) > 128:
        raise ValueError(f"SQL {context} too long: {len(name)} chars (max 128)")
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


def normalize_competitions(raw: Any) -> Tuple[str, ...]:
    """Validate and normalize optional ``competitions`` DagRun parameter."""
    if raw is None or raw == []:
        return ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
        raise ValueError(
            f"competitions must be a list/tuple of non-empty strings, got {raw!r}"
        )
    seen: set[str] = set()
    normalized: List[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise ValueError(f"competitions entries must be strings, got {item!r}")
        slug = item.strip()
        if not slug or not _COMPETITION_SLUG_RE.fullmatch(slug):
            raise ValueError(
                f"Invalid competition slug {item!r}; expected [A-Za-z0-9._-]{{1,64}}"
            )
        if slug not in seen:
            seen.add(slug)
            normalized.append(slug)
    return tuple(sorted(normalized))


def normalize_season_years(raw: Any) -> Tuple[int, ...]:
    """Validate and normalize optional ``season_years`` DagRun parameter."""
    if raw is None or raw == []:
        return ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
        raise ValueError(
            f"season_years must be a list/tuple of integers, got {raw!r}"
        )
    seen: set[int] = set()
    normalized: List[int] = []
    for item in raw:
        if isinstance(item, bool) or not isinstance(item, int):
            raise ValueError(f"season_years entries must be integers, got {item!r}")
        if not (1900 <= item <= 2100):
            raise ValueError(
                f"season_years entry out of range [1900, 2100]: {item!r}"
            )
        if item not in seen:
            seen.add(item)
            normalized.append(item)
    return tuple(sorted(normalized))


def normalize_batch_size(raw: Any) -> int:
    """Validate ``max_partitions_per_batch`` (1..MAX_PARTITIONS_PER_BATCH_CAP)."""
    if raw is None:
        return DEFAULT_MAX_PARTITIONS_PER_BATCH
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(
            f"max_partitions_per_batch must be an integer, got {raw!r}"
        )
    if not (1 <= raw <= MAX_PARTITIONS_PER_BATCH_CAP):
        raise ValueError(
            f"max_partitions_per_batch must be in 1..{MAX_PARTITIONS_PER_BATCH_CAP}, got {raw}"
        )
    return raw


def normalize_full_rebuild(raw: Any) -> bool:
    """Validate ``full_rebuild`` boolean parameter."""
    if raw is None:
        return False
    if not isinstance(raw, bool):
        raise ValueError(f"full_rebuild must be a boolean, got {raw!r}")
    return raw


def _normalize_partition_key(raw: Tuple[Any, Any]) -> PartitionKey:
    comp, year = raw
    if not isinstance(comp, str) or not _COMPETITION_SLUG_RE.fullmatch(comp.strip()):
        raise ValueError(f"Invalid competition_slug in partition key: {comp!r}")
    if isinstance(year, bool):
        raise ValueError(f"Invalid season_year in partition key: {year!r}")
    year_int = int(year)
    if not (1900 <= year_int <= 2100):
        raise ValueError(f"season_year out of range in partition key: {year!r}")
    return (comp.strip(), year_int)


def partitions_where(partitions: Sequence[PartitionKey], alias: str = "") -> str:
    """Render sargable SQL predicate for ``(competition_slug, season_year)`` pairs."""
    if not partitions:
        raise ValueError("partitions must not be empty")
    prefix = f"{_validate_identifier(alias, 'alias')}." if alias else ""
    deduped = sorted({_normalize_partition_key(p) for p in partitions})
    grouped: Dict[str, List[int]] = {}
    for comp, year in deduped:
        grouped.setdefault(comp, []).append(year)

    clauses: List[str] = []
    for comp in sorted(grouped):
        years = sorted(grouped[comp])
        if len(years) == 1:
            clauses.append(
                f"{prefix}competition_slug = {_sql_str(comp)} "
                f"AND {prefix}season_year = {years[0]}"
            )
        else:
            years_sql = ", ".join(str(y) for y in years)
            clauses.append(
                f"{prefix}competition_slug = {_sql_str(comp)} "
                f"AND {prefix}season_year IN ({years_sql})"
            )

    if len(clauses) == 1:
        return clauses[0]

    all_comps = _sql_in(sorted(grouped))
    all_years = ", ".join(str(y) for y in sorted({y for _, y in deduped}))
    disjunction = " OR ".join(f"({c})" for c in clauses)
    return (
        f"({prefix}competition_slug IN ({all_comps}) "
        f"AND {prefix}season_year IN ({all_years}) "
        f"AND ({disjunction}))"
    )


def scope_filter_sql(
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    alias: str = "",
) -> str:
    """Build optional ``AND ...`` predicate for bounded canary filters."""
    prefix = f"{_validate_identifier(alias, 'alias')}." if alias else ""
    parts: List[str] = []
    if competitions:
        parts.append(f"{prefix}competition_slug IN ({_sql_in(competitions)})")
    if season_years:
        years_sql = ", ".join(str(int(y)) for y in season_years)
        parts.append(f"{prefix}season_year IN ({years_sql})")
    return "".join(f"\n  AND {p}" for p in parts)


def _scope_or_partitions_sql(
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    partitions: Sequence[PartitionKey] = (),
    alias: str = "",
) -> str:
    """Build ``AND ...`` predicate from explicit partition batch or scope filters."""
    if partitions:
        return f"\n  AND {partitions_where(partitions, alias=alias)}"
    return scope_filter_sql(competitions, season_years, alias=alias)


def _raise_task_error(message: str) -> None:
    """Raise ``AirflowException`` inside Airflow, or ``RuntimeError`` standalone."""
    try:
        from airflow.exceptions import AirflowException
    except ImportError:
        raise RuntimeError(message)
    raise AirflowException(message)


def _execute(
    conn: Any, sql: str, *, fetch: bool = False
) -> Optional[List[Tuple[Any, ...]]]:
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
    user: str = ESPN_TRINO_USER,
    verify_principal: bool = True,
):
    """Open an HTTPS Trino connection strictly authenticated as ``src_espn``."""
    if user != ESPN_TRINO_USER:
        raise RuntimeError(
            f"ESPN Silver must connect as {ESPN_TRINO_USER!r}, got {user!r}"
        )
    password = espn_silver_password()
    import trino

    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8443")),
        user=ESPN_TRINO_USER,
        catalog=catalog,
        http_scheme="https",
        auth=trino.auth.BasicAuthentication(ESPN_TRINO_USER, password),
        verify=False,
        source=ESPN_TRINO_SOURCE,
        session_properties=dict(ESPN_TRINO_SESSION_PROPERTIES),
    )
    if verify_principal:
        try:
            rows = _execute(conn, "SELECT current_user", fetch=True) or []
            current_user = str(rows[0][0]).strip() if rows and rows[0] else ""
            if current_user != ESPN_TRINO_USER:
                raise RuntimeError(
                    f"Trino principal mismatch: expected {ESPN_TRINO_USER!r}, "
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
    """Return the SHA-256 hex digest of an ESPN Silver ``.sql`` file."""
    path = _resolve_sql_path(sql_file)
    if not path.is_file():
        raise FileNotFoundError(f"ESPN Silver SQL file not found: {path}")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _read_sql_body(sql_file: str) -> str:
    path = _resolve_sql_path(sql_file)
    if not path.is_file():
        raise FileNotFoundError(f"ESPN Silver SQL file not found: {path}")
    body = path.read_text(encoding="utf-8").strip()
    if body.endswith(";"):
        body = body[:-1].rstrip()
    if not body:
        raise ValueError(f"SQL file is empty: {path}")
    return body


def _normalize_watermark_ts(value: Any) -> Optional[str]:
    """Normalize Trino ``TIMESTAMP(6)`` / ISO strings to canonical UTC/naive ISO-6."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            dt = value.astimezone(timezone.utc).replace(tzinfo=None)
        else:
            dt = value
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    text = str(value).strip()
    if not text:
        return None
    iso_candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(iso_candidate.replace(" UTC", "+00:00"))
    except ValueError:
        return text
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed.strftime("%Y-%m-%d %H:%M:%S.%f")


# ---------------------------------------------------------------------------
# Build-state table (stores sql_sha256 per partition without altering Silver DDL)
# ---------------------------------------------------------------------------


def build_state_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS {BUILD_STATE_TABLE} (
    table_name VARCHAR,
    competition_slug VARCHAR,
    season_year INTEGER,
    sql_sha256 VARCHAR,
    fenced_bronze_count BIGINT,
    fenced_bronze_max_ingested_at VARCHAR,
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


def _read_build_state_shas(
    conn: Any,
    table_name: str,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> Dict[PartitionKey, str]:
    scope_where = scope_filter_sql(competitions, season_years)
    rows = (
        _execute(
            conn,
            "SELECT competition_slug, season_year, sql_sha256 "
            f"FROM {BUILD_STATE_TABLE} "
            f"WHERE table_name = {_sql_str(table_name)}{scope_where}",
            fetch=True,
        )
        or []
    )
    result: Dict[PartitionKey, str] = {}
    for comp, year, sha in rows:
        if comp is None or year is None:
            continue
        key = _normalize_partition_key((comp, int(year)))
        result[key] = str(sha or "")
    return result


def _delete_build_state_partitions(
    conn: Any,
    table_name: str,
    partitions: Optional[Sequence[PartitionKey]] = None,
) -> None:
    where = f"table_name = {_sql_str(table_name)}"
    if partitions is not None:
        if not partitions:
            return
        where += f" AND {partitions_where(partitions)}"
    _execute(conn, f"DELETE FROM {BUILD_STATE_TABLE} WHERE {where}")


def _write_build_state_batch(
    conn: Any,
    *,
    table_name: str,
    partitions: Sequence[PartitionKey],
    bronze_slice: Mapping[PartitionKey, PartitionWatermark],
    silver_counts: Mapping[PartitionKey, int],
    sql_sha256: str,
    dag_run_id: str,
    existing_keys: Optional[set[PartitionKey]] = None,
) -> None:
    if not partitions:
        return
    if existing_keys is None:
        _delete_build_state_partitions(conn, table_name, partitions)
    else:
        to_delete = [p for p in partitions if p in existing_keys]
        if to_delete:
            _delete_build_state_partitions(conn, table_name, to_delete)

    values_rows: List[str] = []
    for comp, year in sorted(partitions):
        wm = bronze_slice.get((comp, year), PartitionWatermark(0, None))
        ts_sql = (
            "CAST(NULL AS VARCHAR)"
            if wm.max_ingested_at is None
            else _sql_str(wm.max_ingested_at)
        )
        silver_cnt = int(silver_counts.get((comp, year), 0))
        values_rows.append(
            "    ("
            f"{_sql_str(table_name)}, "
            f"{_sql_str(comp)}, "
            f"{int(year)}, "
            f"{_sql_str(sql_sha256)}, "
            f"CAST({int(wm.row_count)} AS BIGINT), "
            f"{ts_sql}, "
            f"CAST({silver_cnt} AS BIGINT), "
            "CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE), "
            f"{_sql_str(dag_run_id)}"
            ")"
        )
    values_sql = ",\n".join(values_rows)
    _execute(
        conn,
        f"INSERT INTO {BUILD_STATE_TABLE} (\n"
        "    table_name, competition_slug, season_year, sql_sha256,\n"
        "    fenced_bronze_count, fenced_bronze_max_ingested_at,\n"
        "    silver_row_count, built_at, dag_run_id\n"
        ")\nVALUES\n" + values_sql,
    )


# ---------------------------------------------------------------------------
# Fenced Bronze & Silver partition slices and dirty-partition detection
# ---------------------------------------------------------------------------


def _fenced_matches_exists_cte(
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    partitions: Sequence[PartitionKey] = (),
) -> str:
    flt = _scope_or_partitions_sql(competitions, season_years, partitions)
    return f"""fenced_matches AS (
    SELECT DISTINCT
        competition_slug,
        season_year,
        event_id
    FROM iceberg.bronze.espn_match
    WHERE competition_slug IS NOT NULL
      AND season_year IS NOT NULL
      AND event_id IS NOT NULL{flt}
)"""


def _fenced_matches_deep_stage1_cte(
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    partitions: Sequence[PartitionKey] = (),
) -> str:
    flt = _scope_or_partitions_sql(competitions, season_years, partitions, alias="m")
    return f"""fenced_matches AS (
    SELECT
        competition_slug,
        season_year,
        event_id
    FROM (
        SELECT
            m.competition_slug,
            m.season_year,
            m.event_id,
            m.deep_state,
            ROW_NUMBER() OVER (
                PARTITION BY m.competition_slug, m.season_year, m.event_id
                ORDER BY m._ingested_at DESC NULLS LAST,
                    m._source_fetched_at DESC NULLS LAST,
                    m._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_match m
        WHERE m.competition_slug IS NOT NULL
          AND m.season_year IS NOT NULL
          AND m.event_id IS NOT NULL{flt}
    ) ranked_matches
    WHERE rn = 1
      AND deep_state = 'completed'
)"""


def _fenced_matches_deep_stage2_ctes(
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    partitions: Sequence[PartitionKey] = (),
) -> str:
    stage1 = _fenced_matches_deep_stage1_cte(
        competitions=competitions, season_years=season_years, partitions=partitions
    )
    flt_t = _scope_or_partitions_sql(competitions, season_years, partitions, alias="t")
    return f"""{stage1},
dedup_team_stats AS (
    SELECT
        competition_slug,
        season_year,
        event_id,
        team_id,
        deep_stats_json
    FROM (
        SELECT
            t.competition_slug,
            t.season_year,
            t.event_id,
            t.team_id,
            t.deep_stats_json,
            ROW_NUMBER() OVER (
                PARTITION BY t.competition_slug, t.season_year, t.event_id, t.team_id
                ORDER BY t._ingested_at DESC NULLS LAST,
                    t._source_fetched_at DESC NULLS LAST,
                    t._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_team_stats t
        WHERE t.competition_slug IS NOT NULL
          AND t.season_year IS NOT NULL
          AND t.event_id IS NOT NULL
          AND t.team_id IS NOT NULL{flt_t}
    ) ranked_teams
    WHERE rn = 1
),
fenced_stage2_matches AS (
    SELECT
        t.competition_slug,
        t.season_year,
        t.event_id
    FROM dedup_team_stats t
    INNER JOIN fenced_matches m
        ON m.competition_slug = t.competition_slug
       AND m.season_year = t.season_year
       AND m.event_id = t.event_id
    GROUP BY t.competition_slug, t.season_year, t.event_id
    HAVING COUNT(*) = 2
       AND COUNT(
           CASE
               WHEN json_extract_scalar(t.deep_stats_json, '$.players_state') = 'completed'
               THEN 1
           END
       ) = 2
)"""


def _dedup_source_cte(
    spec: EspnSilverTable,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    join_fence_cte: Optional[str] = None,
    require_deep_json: bool = False,
) -> str:
    flt = scope_filter_sql(competitions, season_years, alias="s")
    if spec.table_name == "espn_matches":
        pk_cols = ("competition_slug", "season_year", "event_id")
    elif spec.table_name in ("espn_match_teams", "espn_match_team_deep_stats"):
        pk_cols = ("competition_slug", "season_year", "event_id", "team_id")
    elif spec.table_name in ("espn_match_lineups", "espn_match_player_deep_stats"):
        pk_cols = (
            "competition_slug",
            "season_year",
            "event_id",
            "team_id",
            "athlete_id",
        )
    elif spec.table_name == "espn_match_events":
        pk_cols = ("competition_slug", "season_year", "event_id", "kind", "event_key")
    elif spec.table_name == "espn_match_plays":
        pk_cols = ("competition_slug", "season_year", "event_id", "play_id")
    else:
        raise ValueError(f"Unsupported ESPN Silver table: {spec.table_name!r}")

    part_expr = ", ".join(f"s.{c}" for c in pk_cols)
    null_preds = "\n          AND ".join(f"s.{c} IS NOT NULL" for c in pk_cols)
    join_sql = ""
    if join_fence_cte:
        join_sql = (
            f"\n        INNER JOIN {join_fence_cte} m\n"
            "            ON m.competition_slug = s.competition_slug\n"
            "           AND m.season_year = s.season_year\n"
            "           AND m.event_id = s.event_id"
        )
    extra_cols = ", s.deep_stats_json" if require_deep_json else ""
    extra_where = "\n      AND deep_stats_json IS NOT NULL" if require_deep_json else ""
    return f"""dedup AS (
    SELECT *
    FROM (
        SELECT
            s.competition_slug,
            s.season_year,
            s._ingested_at{extra_cols},
            ROW_NUMBER() OVER (
                PARTITION BY {part_expr}
                ORDER BY s._ingested_at DESC NULLS LAST,
                    s._source_fetched_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.{spec.bronze_source} s{join_sql}
        WHERE {null_preds}{flt}
    ) ranked
    WHERE rn = 1{extra_where}
)"""


def _eav_unnest_ctes() -> str:
    return """categories AS (
    SELECT
        d.*,
        NULLIF(TRIM(json_extract_scalar(c.category_j, '$.name')), '') AS stat_category,
        c.category_j
    FROM dedup d
    CROSS JOIN UNNEST(
        TRY_CAST(
            json_extract(d.deep_stats_json, '$.statistics.splits.categories')
            AS ARRAY(JSON)
        )
    ) AS c(category_j)
),
stats AS (
    SELECT
        c.competition_slug,
        c.season_year,
        c._ingested_at,
        c.stat_category,
        NULLIF(TRIM(json_extract_scalar(s.stat_j, '$.name')), '') AS stat_name
    FROM categories c
    CROSS JOIN UNNEST(
        TRY_CAST(json_extract(c.category_j, '$.stats') AS ARRAY(JSON))
    ) AS s(stat_j)
)"""


def build_fenced_bronze_slice_sql(
    spec: EspnSilverTable,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> str:
    """Build SQL returning fenced Bronze ``(competition_slug, season_year, count, max_ingested_at)``."""
    ctes: List[str] = []
    final_from = "dedup"
    final_where = ""
    if spec.fencing == "none":
        ctes.append(
            _dedup_source_cte(
                spec, competitions=competitions, season_years=season_years
            )
        )
    elif spec.fencing == "match_exists":
        ctes.append(
            _fenced_matches_exists_cte(
                competitions=competitions, season_years=season_years
            )
        )
        ctes.append(
            _dedup_source_cte(
                spec,
                competitions=competitions,
                season_years=season_years,
                join_fence_cte="fenced_matches",
            )
        )
    elif spec.fencing == "deep_stage1":
        ctes.append(
            _fenced_matches_deep_stage1_cte(
                competitions=competitions, season_years=season_years
            )
        )
        ctes.append(
            _dedup_source_cte(
                spec,
                competitions=competitions,
                season_years=season_years,
                join_fence_cte="fenced_matches",
            )
        )
    elif spec.fencing == "deep_stage1_eav":
        ctes.append(
            _fenced_matches_deep_stage1_cte(
                competitions=competitions, season_years=season_years
            )
        )
        ctes.append(
            _dedup_source_cte(
                spec,
                competitions=competitions,
                season_years=season_years,
                join_fence_cte="fenced_matches",
                require_deep_json=True,
            )
        )
        ctes.append(_eav_unnest_ctes())
        final_from = "stats"
        final_where = "\nWHERE stat_category IS NOT NULL\n  AND stat_name IS NOT NULL"
    elif spec.fencing == "deep_stage2_eav":
        ctes.append(
            _fenced_matches_deep_stage2_ctes(
                competitions=competitions, season_years=season_years
            )
        )
        ctes.append(
            _dedup_source_cte(
                spec,
                competitions=competitions,
                season_years=season_years,
                join_fence_cte="fenced_stage2_matches",
                require_deep_json=True,
            )
        )
        ctes.append(_eav_unnest_ctes())
        final_from = "stats"
        final_where = "\nWHERE stat_category IS NOT NULL\n  AND stat_name IS NOT NULL"
    else:
        raise ValueError(f"Unknown fencing mode: {spec.fencing!r}")

    return (
        "WITH\n"
        + ",\n".join(ctes)
        + f"\nSELECT\n"
        "    competition_slug,\n"
        "    season_year,\n"
        "    COUNT(*) AS row_count,\n"
        "    CAST(MAX(_ingested_at) AS VARCHAR) AS max_ingested_at\n"
        f"FROM {final_from}{final_where}\n"
        "GROUP BY competition_slug, season_year"
    )


def build_silver_slice_sql(
    spec: EspnSilverTable,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> str:
    """Build SQL returning live Silver ``(competition_slug, season_year, count, max_bronze_ingested_at)``."""
    _validate_identifier(spec.table_name, "table")
    flt = scope_filter_sql(competitions, season_years)
    return (
        "SELECT\n"
        "    competition_slug,\n"
        "    season_year,\n"
        "    COUNT(*) AS row_count,\n"
        "    CAST(MAX(_bronze_ingested_at) AS VARCHAR) AS max_ingested_at\n"
        f"FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}\n"
        f"WHERE competition_slug IS NOT NULL\n"
        f"  AND season_year IS NOT NULL{flt}\n"
        "GROUP BY competition_slug, season_year"
    )


def diff_partition_slices(
    *,
    live_exists: bool,
    bronze_slice: Mapping[PartitionKey, PartitionWatermark],
    silver_slice: Mapping[PartitionKey, PartitionWatermark],
    state_sql_shas: Mapping[PartitionKey, str],
    sql_sha256: str,
    full_rebuild: bool = False,
) -> Tuple[List[PartitionKey], List[PartitionKey]]:
    """Return ``(dirty_partitions, vanished_partitions)`` sorted deterministically."""
    dirty: List[PartitionKey] = []
    for pkey in sorted(bronze_slice):
        b_wm = bronze_slice[pkey]
        if b_wm.row_count <= 0:
            continue
        s_wm = silver_slice.get(pkey)
        if (
            full_rebuild
            or not live_exists
            or s_wm is None
            or s_wm.row_count != b_wm.row_count
            or _normalize_watermark_ts(s_wm.max_ingested_at)
            != _normalize_watermark_ts(b_wm.max_ingested_at)
            or state_sql_shas.get(pkey) != sql_sha256
        ):
            dirty.append(pkey)

    vanished = sorted(
        pkey
        for pkey, s_wm in silver_slice.items()
        if s_wm.row_count > 0
        and (pkey not in bronze_slice or bronze_slice[pkey].row_count <= 0)
    )
    return dirty, vanished


def _fetch_slice_map(conn: Any, sql: str) -> Dict[PartitionKey, PartitionWatermark]:
    rows = _execute(conn, sql, fetch=True) or []
    out: Dict[PartitionKey, PartitionWatermark] = {}
    for comp, year, row_count, max_ts in rows:
        if comp is None or year is None:
            continue
        pkey = _normalize_partition_key((comp, int(year)))
        out[pkey] = PartitionWatermark(
            row_count=int(row_count or 0),
            max_ingested_at=_normalize_watermark_ts(max_ts),
        )
    return out


def detect_dirty_partitions(
    conn: Any,
    table_name: str,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    full_rebuild: bool = False,
) -> DirtyPartitionPlan:
    """Inspect fenced Bronze, live Silver, and SQL SHA-256 to find dirty partitions."""
    if table_name not in ESPN_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown ESPN Silver table: {table_name!r}")
    spec = ESPN_SILVER_TABLES_BY_NAME[table_name]
    sql_sha = template_sql_sha256(spec.sql_file)

    live_exists = _table_exists(conn, SILVER_CATALOG, SILVER_SCHEMA, spec.table_name)
    bronze_slice = _fetch_slice_map(
        conn,
        build_fenced_bronze_slice_sql(
            spec, competitions=competitions, season_years=season_years
        ),
    )
    silver_slice: Dict[PartitionKey, PartitionWatermark] = {}
    if live_exists:
        silver_slice = _fetch_slice_map(
            conn,
            build_silver_slice_sql(
                spec, competitions=competitions, season_years=season_years
            ),
        )
    state_shas = _read_build_state_shas(
        conn,
        spec.table_name,
        competitions=competitions,
        season_years=season_years,
    )
    dirty, vanished = diff_partition_slices(
        live_exists=live_exists,
        bronze_slice=bronze_slice,
        silver_slice=silver_slice,
        state_sql_shas=state_shas,
        sql_sha256=sql_sha,
        full_rebuild=full_rebuild,
    )
    return DirtyPartitionPlan(
        table_name=spec.table_name,
        sql_sha256=sql_sha,
        live_exists=live_exists,
        dirty_partitions=tuple(dirty),
        vanished_partitions=tuple(vanished),
        bronze_slice=bronze_slice,
        silver_slice=silver_slice,
    )


# ---------------------------------------------------------------------------
# Stage build, completeness guard, schema verification, and DELETE + INSERT
# ---------------------------------------------------------------------------


def _parse_show_create_partitioning(ddl: str) -> Tuple[str, ...]:
    match = re.search(
        r"partitioning\s*=\s*ARRAY\s*\[([^\]]+)\]",
        ddl,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not match:
        return ()
    entries = re.findall(r"['\"]([^'\"]+)['\"]", match.group(1))
    return tuple(entry.strip().lower() for entry in entries if entry.strip())


def _describe_table_schema(
    conn: Any,
    catalog: str,
    schema: str,
    table_name: str,
    *,
    expected_partition_cols: Optional[Tuple[str, ...]] = None,
) -> List[Tuple[str, str]]:
    _validate_identifier(catalog, "catalog")
    _validate_identifier(schema, "schema")
    _validate_identifier(table_name, "table")
    rows = _execute(conn, f"DESCRIBE {catalog}.{schema}.{table_name}", fetch=True) or []
    cols: List[Tuple[str, str]] = []
    has_extra = False
    partition_cols: List[str] = []
    for row in rows:
        if not row or not str(row[0]).strip():
            continue
        col_name = str(row[0]).strip().lower()
        col_type = re.sub(r"\bvarchar\(\d+\)", "varchar", str(row[1]).strip().lower())
        cols.append((col_name, col_type))
        if len(row) > 2:
            has_extra = True
            extra = str(row[2] or "").strip().lower()
            if "partition key" in extra:
                partition_cols.append(col_name)
    if expected_partition_cols and has_extra:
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
            partition_cols = list(_parse_show_create_partitioning(ddl))
        expected_lower = [c.lower() for c in expected_partition_cols]
        if partition_cols != expected_lower:
            _raise_task_error(
                f"{catalog}.{schema}.{table_name}: expected partition columns "
                f"{expected_lower}, got {partition_cols}"
            )
    return cols


def _is_positional_schema_drift(exc: BaseException) -> bool:
    """True for Trino #741 positional ``ICEBERG_COMMIT_ERROR`` on CREATE OR REPLACE."""
    msg = str(exc)
    return "ICEBERG_COMMIT_ERROR" in msg and "respective positions" in msg


def _create_or_replace_empty_partitioned(
    conn: Any,
    full_table: str,
    stage_fqn: str,
    partition_cols: Tuple[str, ...],
) -> None:
    part_arr = ", ".join(_sql_str(c) for c in partition_cols)
    ctas = (
        f"CREATE OR REPLACE TABLE {full_table}\n"
        f"WITH (format = 'PARQUET', partitioning = ARRAY[{part_arr}])\n"
        f"AS\nSELECT * FROM {stage_fqn} WHERE FALSE"
    )
    try:
        _execute(conn, ctas)
    except Exception as exc:
        if not _is_positional_schema_drift(exc):
            raise
        logger.warning(
            "%s: positional schema drift (#741), dropping and recreating empty table",
            full_table,
        )
        _execute(conn, f"DROP TABLE IF EXISTS {full_table}")
        _execute(
            conn,
            f"CREATE TABLE IF NOT EXISTS {full_table}\n"
            f"WITH (format = 'PARQUET', partitioning = ARRAY[{part_arr}])\n"
            f"AS\nSELECT * FROM {stage_fqn} WHERE FALSE",
        )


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


def rebuild_dirty_partitions(
    conn: Any,
    table_name: str,
    plan: DirtyPartitionPlan,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    max_partitions_per_batch: int = DEFAULT_MAX_PARTITIONS_PER_BATCH,
    full_rebuild: bool = False,
    dag_run_id: str = "manual",
) -> Dict[str, Any]:
    """Rebuild dirty partitions in batches via stage -> completeness guard -> DELETE + INSERT."""
    if table_name not in ESPN_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown ESPN Silver table: {table_name!r}")
    spec = ESPN_SILVER_TABLES_BY_NAME[table_name]
    batch_size = normalize_batch_size(max_partitions_per_batch)
    full_table = f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}"
    stage_name = f"{spec.table_name}__silver_stage"
    _validate_identifier(stage_name, "stage table")
    stage_fqn = f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{stage_name}"
    sql_body = _read_sql_body(spec.sql_file)
    live_exists = plan.live_exists

    if plan.vanished_partitions:
        if spec.is_anchor and not plan.bronze_slice:
            _raise_task_error(
                f"{full_table}: anchor Bronze slice is empty — refusing to wipe "
                f"existing Silver partitions {list(plan.vanished_partitions)}"
            )
        if not full_rebuild:
            _raise_task_error(
                f"{full_table}: previously built partition(s) vanished from fenced Bronze "
                f"{list(plan.vanished_partitions)} (pass full_rebuild=True to prune)"
            )
        logger.warning(
            "%s: pruning %d vanished partition(s) (full_rebuild=True): %s",
            full_table,
            len(plan.vanished_partitions),
            list(plan.vanished_partitions),
        )
        if live_exists:
            _execute(
                conn,
                f"DELETE FROM {full_table} WHERE {partitions_where(plan.vanished_partitions)}",
            )
        _delete_build_state_partitions(conn, spec.table_name, plan.vanished_partitions)

    if not plan.dirty_partitions:
        if not live_exists:
            part_arr = ", ".join(_sql_str(c) for c in spec.partition_columns)
            _execute(
                conn,
                f"CREATE TABLE IF NOT EXISTS {full_table}\n"
                f"WITH (format = 'PARQUET', partitioning = ARRAY[{part_arr}])\n"
                "AS\n"
                "SELECT *, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) "
                "AS _silver_created_at\n"
                f"FROM (\n{sql_body}\n) AS __espn_src\n"
                "WHERE FALSE",
            )
            logger.info("%s: created empty partitioned table (0 fenced partitions)", full_table)
            return {
                "table": full_table,
                "status": "created_empty",
                "rebuilt_partitions": [],
                "pruned_partitions": [list(p) for p in plan.vanished_partitions],
                "sql_sha256": plan.sql_sha256,
            }

        logger.info(
            "%s: skipped_unchanged (competitions=%s, season_years=%s)",
            full_table,
            list(competitions),
            list(season_years),
        )
        return {
            "table": full_table,
            "status": "skipped_unchanged",
            "rebuilt_partitions": [],
            "pruned_partitions": [list(p) for p in plan.vanished_partitions],
            "sql_sha256": plan.sql_sha256,
        }

    existing_state_keys = set(
        _read_build_state_shas(
            conn,
            spec.table_name,
            competitions=competitions,
            season_years=season_years,
        )
    )
    rebuilt_counts: Dict[str, int] = {}
    distinct_expr = _distinct_key_expr(spec.natural_key)
    null_expr = _null_key_or_ts_expr(spec.natural_key)
    part_arr = ", ".join(_sql_str(c) for c in spec.partition_columns)

    dirty_list = list(plan.dirty_partitions)
    batches = [
        dirty_list[i : i + batch_size]
        for i in range(0, len(dirty_list), batch_size)
    ]

    for batch_idx, batch_keys in enumerate(batches):
        batch_where = partitions_where(batch_keys)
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
                f"FROM (\n{sql_body}\n) AS __espn_src\n"
                f"WHERE {batch_where}",
            )

            hygiene_rows = (
                _execute(
                    conn,
                    "SELECT\n"
                    "    COUNT(*) AS total_rows,\n"
                    f"    {distinct_expr} AS distinct_key_rows,\n"
                    f"    {null_expr} AS null_key_or_ts_rows,\n"
                    f"    COALESCE(SUM(CASE WHEN NOT ({batch_where}) THEN 1 ELSE 0 END), 0) "
                    "AS out_of_scope_rows\n"
                    f"FROM {stage_fqn}",
                    fetch=True,
                )
                or [(0, 0, 0, 0)]
            )
            total_rows = int(hygiene_rows[0][0] or 0)
            distinct_rows = int(hygiene_rows[0][1] or 0)
            null_rows = int(hygiene_rows[0][2] or 0)
            out_of_scope = int(hygiene_rows[0][3] or 0)

            if distinct_rows != total_rows:
                _raise_task_error(
                    f"{full_table} batch {batch_idx + 1}/{len(batches)}: stage has duplicate "
                    f"natural keys (total_rows={total_rows}, distinct_key_rows={distinct_rows}) "
                    "— live table left untouched"
                )
            if null_rows > 0:
                _raise_task_error(
                    f"{full_table} batch {batch_idx + 1}/{len(batches)}: stage has {null_rows} "
                    "row(s) with NULL natural key or _silver_created_at — live table left untouched"
                )
            if out_of_scope > 0:
                _raise_task_error(
                    f"{full_table} batch {batch_idx + 1}/{len(batches)}: stage leaked "
                    f"{out_of_scope} out-of-scope row(s) — live table left untouched"
                )

            part_count_rows = (
                _execute(
                    conn,
                    "SELECT competition_slug, season_year, COUNT(*) "
                    f"FROM {stage_fqn} GROUP BY competition_slug, season_year",
                    fetch=True,
                )
                or []
            )
            stage_counts: Dict[PartitionKey, int] = {
                _normalize_partition_key((r[0], int(r[1]))): int(r[2] or 0)
                for r in part_count_rows
                if r[0] is not None and r[1] is not None
            }

            for pkey in batch_keys:
                bronze_cnt = (
                    plan.bronze_slice[pkey].row_count
                    if pkey in plan.bronze_slice
                    else 0
                )
                prev_silver_cnt = (
                    plan.silver_slice[pkey].row_count
                    if pkey in plan.silver_slice
                    else 0
                )
                stage_cnt = stage_counts.get(pkey, 0)
                if bronze_cnt > 0 and stage_cnt == 0:
                    _raise_task_error(
                        f"{full_table} partition {pkey}: completeness guard refused empty "
                        f"stage (fenced_bronze={bronze_cnt}, stage=0) — live table left untouched"
                    )
                if prev_silver_cnt > 0 and stage_cnt == 0 and not (
                    bronze_cnt == 0 and full_rebuild
                ):
                    _raise_task_error(
                        f"{full_table} partition {pkey}: completeness guard refused wiping "
                        f"non-empty Silver ({prev_silver_cnt}) with empty stage"
                    )
                if bronze_cnt > 0 and stage_cnt < MIN_COMPLETENESS_RATIO * bronze_cnt:
                    _raise_task_error(
                        f"{full_table} partition {pkey}: completeness guard failed "
                        f"(stage={stage_cnt} < {MIN_COMPLETENESS_RATIO * 100:.0f}% of "
                        f"fenced_bronze={bronze_cnt}) — live table left untouched"
                    )

            skip_delete = False
            if not live_exists:
                _execute(
                    conn,
                    f"CREATE TABLE IF NOT EXISTS {full_table}\n"
                    f"WITH (format = 'PARQUET', partitioning = ARRAY[{part_arr}])\n"
                    f"AS\nSELECT * FROM {stage_fqn} WHERE FALSE",
                )
                live_exists = True
                skip_delete = True
            else:
                live_schema = _describe_table_schema(
                    conn,
                    SILVER_CATALOG,
                    SILVER_SCHEMA,
                    spec.table_name,
                    expected_partition_cols=spec.partition_columns,
                )
                stage_schema = _describe_table_schema(
                    conn, SILVER_CATALOG, SILVER_SCHEMA, stage_name
                )
                if live_schema != stage_schema:
                    if (
                        full_rebuild
                        and not competitions
                        and not season_years
                        and batch_idx == 0
                    ):
                        logger.warning(
                            "%s: schema drift detected under unfiltered full_rebuild=True; "
                            "recreating empty partitioned table before rebuild",
                            full_table,
                        )
                        _create_or_replace_empty_partitioned(
                            conn, full_table, stage_fqn, spec.partition_columns
                        )
                        _delete_build_state_partitions(conn, spec.table_name)
                        existing_state_keys.clear()
                        skip_delete = True
                    else:
                        _raise_task_error(
                            f"{full_table} batch {batch_idx + 1}/{len(batches)}: schema "
                            f"mismatch vs stage before DELETE (live={live_schema}, "
                            f"stage={stage_schema})"
                        )

            if not skip_delete:
                _execute(conn, f"DELETE FROM {full_table}\nWHERE {batch_where}")
            _execute(conn, f"INSERT INTO {full_table}\nSELECT * FROM {stage_fqn}")

            _write_build_state_batch(
                conn,
                table_name=spec.table_name,
                partitions=batch_keys,
                bronze_slice=plan.bronze_slice,
                silver_counts=stage_counts,
                sql_sha256=plan.sql_sha256,
                dag_run_id=dag_run_id,
                existing_keys=existing_state_keys,
            )
            existing_state_keys.update(batch_keys)
            for pkey in batch_keys:
                rebuilt_counts[f"{pkey[0]}:{pkey[1]}"] = stage_counts.get(pkey, 0)
            logger.info(
                "%s batch %d/%d: rebuilt %d partition(s), %d rows",
                full_table,
                batch_idx + 1,
                len(batches),
                len(batch_keys),
                total_rows,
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
        "rebuilt_partitions": [list(p) for p in dirty_list],
        "partition_rows": rebuilt_counts,
        "pruned_partitions": [list(p) for p in plan.vanished_partitions],
        "batches": len(batches),
        "sql_sha256": plan.sql_sha256,
    }


def _dag_run_id_from_context(context: Mapping[str, Any]) -> str:
    dag_run = context.get("dag_run")
    dr_id = getattr(dag_run, "run_id", None) if dag_run is not None else None
    if dr_id is None:
        dr_id = context.get("run_id")
    if dr_id is not None and str(dr_id).strip():
        return str(dr_id).strip()
    return "manual"


def run_espn_silver_transform(table_name: str, **context: Any) -> Dict[str, Any]:
    """Airflow task callable: incrementally rebuild dirty partitions for one ESPN Silver table."""
    if table_name not in ESPN_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown ESPN Silver table: {table_name!r}")
    params = context.get("params") or {}
    competitions = normalize_competitions(params.get("competitions"))
    season_years = normalize_season_years(params.get("season_years"))
    batch_size = normalize_batch_size(params.get("max_partitions_per_batch"))
    full_rebuild = normalize_full_rebuild(params.get("full_rebuild"))
    dag_run_id = _dag_run_id_from_context(context)

    conn = _open_trino_connection()
    try:
        _ensure_build_infrastructure(conn)
        plan = detect_dirty_partitions(
            conn,
            table_name,
            competitions=competitions,
            season_years=season_years,
            full_rebuild=full_rebuild,
        )
        return rebuild_dirty_partitions(
            conn,
            table_name,
            plan,
            competitions=competitions,
            season_years=season_years,
            max_partitions_per_batch=batch_size,
            full_rebuild=full_rebuild,
            dag_run_id=dag_run_id,
        )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Bronze <-> Silver reconciliation & range DQ checks
# ---------------------------------------------------------------------------


def build_bronze_reconciliation_sql(
    spec: EspnSilverTable,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    partitions: Sequence[PartitionKey] = (),
) -> str:
    """Build single-snapshot query returning ``(raw_bronze_keys, fenced_bronze_keys, in_flight_unfenced_keys)``."""
    flt_s = _scope_or_partitions_sql(competitions, season_years, partitions, alias="s")
    if spec.fencing == "none":
        return f"""WITH scoped AS (
    SELECT DISTINCT competition_slug, season_year, event_id
    FROM iceberg.bronze.espn_match s
    WHERE s.competition_slug IS NOT NULL
      AND s.season_year IS NOT NULL
      AND s.event_id IS NOT NULL{flt_s}
)
SELECT
    COUNT(*) AS raw_bronze_keys,
    COUNT(*) AS fenced_bronze_keys,
    CAST(0 AS BIGINT) AS in_flight_unfenced_keys
FROM scoped""".strip()

    if spec.fencing == "match_exists":
        fence_cte = _fenced_matches_exists_cte(
            competitions=competitions, season_years=season_years, partitions=partitions
        )
        fence_name = "fenced_matches"
    elif spec.fencing in ("deep_stage1", "deep_stage1_eav"):
        fence_cte = _fenced_matches_deep_stage1_cte(
            competitions=competitions, season_years=season_years, partitions=partitions
        )
        fence_name = "fenced_matches"
    elif spec.fencing == "deep_stage2_eav":
        fence_cte = _fenced_matches_deep_stage2_ctes(
            competitions=competitions, season_years=season_years, partitions=partitions
        )
        fence_name = "fenced_stage2_matches"
    else:
        raise ValueError(f"Unknown fencing mode: {spec.fencing!r}")

    if spec.fencing in ("match_exists", "deep_stage1"):
        nk_select = ", ".join(f"s.{c}" for c in spec.natural_key)
        nk_nulls = "\n      AND ".join(f"s.{c} IS NOT NULL" for c in spec.natural_key)
        return f"""WITH
{fence_cte},
distinct_keys AS (
    SELECT DISTINCT
        {nk_select},
        (m.event_id IS NOT NULL) AS is_fenced
    FROM iceberg.bronze.{spec.bronze_source} s
    LEFT JOIN {fence_name} m
        ON m.competition_slug = s.competition_slug
       AND m.season_year = s.season_year
       AND m.event_id = s.event_id
    WHERE {nk_nulls}{flt_s}
)
SELECT
    COUNT(*) AS raw_bronze_keys,
    COALESCE(SUM(CASE WHEN is_fenced THEN 1 ELSE 0 END), 0) AS fenced_bronze_keys,
    COALESCE(SUM(CASE WHEN NOT is_fenced THEN 1 ELSE 0 END), 0) AS in_flight_unfenced_keys
FROM distinct_keys""".strip()

    # EAV deep tables: deduplicate parent entity first, attach fence flag, then UNNEST.
    if spec.table_name == "espn_match_team_deep_stats":
        parent_cols = ("competition_slug", "season_year", "event_id", "team_id")
    else:
        parent_cols = (
            "competition_slug",
            "season_year",
            "event_id",
            "team_id",
            "athlete_id",
        )
    parent_part = ", ".join(f"s.{c}" for c in parent_cols)
    parent_nulls = "\n          AND ".join(f"s.{c} IS NOT NULL" for c in parent_cols)
    return f"""WITH
{fence_cte},
dedup_unfenced AS (
    SELECT *
    FROM (
        SELECT
            s.competition_slug,
            s.season_year,
            s.event_id,
            s.team_id{', s.athlete_id' if 'athlete_id' in parent_cols else ''},
            s.deep_stats_json,
            (m.event_id IS NOT NULL) AS is_fenced,
            ROW_NUMBER() OVER (
                PARTITION BY {parent_part}
                ORDER BY s._ingested_at DESC NULLS LAST,
                    s._source_fetched_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.{spec.bronze_source} s
        LEFT JOIN {fence_name} m
            ON m.competition_slug = s.competition_slug
           AND m.season_year = s.season_year
           AND m.event_id = s.event_id
        WHERE {parent_nulls}{flt_s}
    ) ranked
    WHERE rn = 1
      AND deep_stats_json IS NOT NULL
),
categories AS (
    SELECT
        d.*,
        NULLIF(TRIM(json_extract_scalar(c.category_j, '$.name')), '') AS stat_category,
        c.category_j
    FROM dedup_unfenced d
    CROSS JOIN UNNEST(
        TRY_CAST(
            json_extract(d.deep_stats_json, '$.statistics.splits.categories')
            AS ARRAY(JSON)
        )
    ) AS c(category_j)
),
stats AS (
    SELECT DISTINCT
        {', '.join(f'c.{c}' for c in parent_cols)},
        c.stat_category,
        NULLIF(TRIM(json_extract_scalar(s.stat_j, '$.name')), '') AS stat_name,
        c.is_fenced
    FROM categories c
    CROSS JOIN UNNEST(
        TRY_CAST(json_extract(c.category_j, '$.stats') AS ARRAY(JSON))
    ) AS s(stat_j)
    WHERE c.stat_category IS NOT NULL
      AND NULLIF(TRIM(json_extract_scalar(s.stat_j, '$.name')), '') IS NOT NULL
)
SELECT
    COUNT(*) AS raw_bronze_keys,
    COALESCE(SUM(CASE WHEN is_fenced THEN 1 ELSE 0 END), 0) AS fenced_bronze_keys,
    COALESCE(SUM(CASE WHEN NOT is_fenced THEN 1 ELSE 0 END), 0) AS in_flight_unfenced_keys
FROM stats""".strip()


def build_silver_table_reconciliation_sql(
    spec: EspnSilverTable,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    partitions: Sequence[PartitionKey] = (),
) -> str:
    """Build single-table Silver reconciliation query returning ``(silver_rows, distinct_key_rows, null_key_or_ts_rows)``."""
    _validate_identifier(spec.table_name, "table")
    for col in spec.natural_key:
        _validate_identifier(col, "column")
    flt = _scope_or_partitions_sql(competitions, season_years, partitions)
    where_clause = f"\nWHERE 1 = 1{flt}" if flt else ""
    distinct_expr = _distinct_key_expr(spec.natural_key)
    null_expr = _null_key_or_ts_expr(spec.natural_key)
    return (
        f"SELECT\n"
        f"    COUNT(*) AS silver_rows,\n"
        f"    {distinct_expr} AS distinct_key_rows,\n"
        f"    {null_expr} AS null_key_or_ts_rows\n"
        f"FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}{where_clause}"
    )


_RECONCILE_PARTITION_CHUNKED_FENCING = frozenset(
    {"deep_stage1", "deep_stage1_eav", "deep_stage2_eav"}
)
_RECONCILE_YEAR_CHUNKED_TABLES = frozenset(
    {"espn_match_lineups", "espn_match_events"}
)


def build_silver_null_partition_sql(
    specs: Sequence[EspnSilverTable],
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> str:
    """Count rows excluded by partition/year chunk predicates so chunked scans stay fail-closed."""
    flt = scope_filter_sql(competitions, season_years)
    branches: List[str] = []
    for spec in specs:
        _validate_identifier(spec.table_name, "table")
        if spec.fencing in _RECONCILE_PARTITION_CHUNKED_FENCING:
            null_pred = "(competition_slug IS NULL OR season_year IS NULL)"
        else:
            null_pred = "season_year IS NULL"
        branches.append(
            f"SELECT\n"
            f"    {_sql_str(spec.table_name)} AS table_name,\n"
            f"    COUNT(*) AS null_partition_rows\n"
            f"FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}\n"
            f"WHERE {null_pred}{flt}"
        )
    return "\nUNION ALL\n".join(branches)


def _discover_reconcile_partitions(
    conn: Any,
    full_table: str,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
    require_deep_json: bool = False,
) -> List[PartitionKey]:
    flt = scope_filter_sql(competitions, season_years)
    extra = "\n  AND deep_stats_json IS NOT NULL" if require_deep_json else ""
    sql = (
        "SELECT DISTINCT competition_slug, season_year\n"
        f"FROM {full_table}\n"
        f"WHERE competition_slug IS NOT NULL\n"
        f"  AND season_year IS NOT NULL{extra}{flt}\n"
        "ORDER BY competition_slug, season_year"
    )
    rows = _execute(conn, sql, fetch=True) or []
    return [_normalize_partition_key((r[0], r[1])) for r in rows]


def _discover_reconcile_years(
    conn: Any,
    full_table: str,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> List[int]:
    flt = scope_filter_sql(competitions, season_years)
    sql = (
        "SELECT DISTINCT season_year\n"
        f"FROM {full_table}\n"
        f"WHERE season_year IS NOT NULL{flt}\n"
        "ORDER BY season_year"
    )
    rows = _execute(conn, sql, fetch=True) or []
    return sorted({int(r[0]) for r in rows if r and r[0] is not None})


def _reconcile_bronze_table(
    conn: Any,
    spec: EspnSilverTable,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> Tuple[int, int, int]:
    """Count ``(raw_bronze_keys, fenced_bronze_keys, in_flight_unfenced_keys)`` with bounded Trino memory."""
    bronze_fqn = f"{SILVER_CATALOG}.{BRONZE_SCHEMA}.{spec.bronze_source}"
    if spec.fencing in _RECONCILE_PARTITION_CHUNKED_FENCING:
        parts = _discover_reconcile_partitions(
            conn,
            bronze_fqn,
            competitions=competitions,
            season_years=season_years,
            require_deep_json=spec.fencing in ("deep_stage1_eav", "deep_stage2_eav"),
        )
        if not parts:
            return (0, 0, 0)
        totals = [0, 0, 0]
        for i in range(0, len(parts), RECONCILE_DEEP_PARTITIONS_PER_BATCH):
            batch = parts[i : i + RECONCILE_DEEP_PARTITIONS_PER_BATCH]
            b_sql = build_bronze_reconciliation_sql(spec, partitions=batch)
            b_rows = _execute(conn, b_sql, fetch=True) or []
            if len(b_rows) != 1:
                raise RuntimeError(
                    f"{spec.table_name}: bronze reconciliation returned {len(b_rows)} rows"
                )
            totals[0] += int(b_rows[0][0] or 0)
            totals[1] += int(b_rows[0][1] or 0)
            totals[2] += int(b_rows[0][2] or 0)
        return (totals[0], totals[1], totals[2])

    if spec.table_name in _RECONCILE_YEAR_CHUNKED_TABLES:
        years = _discover_reconcile_years(
            conn, bronze_fqn, competitions=competitions, season_years=season_years
        )
        if not years:
            return (0, 0, 0)
        totals = [0, 0, 0]
        for yr in years:
            b_sql = build_bronze_reconciliation_sql(
                spec, competitions=competitions, season_years=(yr,)
            )
            b_rows = _execute(conn, b_sql, fetch=True) or []
            if len(b_rows) != 1:
                raise RuntimeError(
                    f"{spec.table_name}: bronze reconciliation returned {len(b_rows)} rows"
                )
            totals[0] += int(b_rows[0][0] or 0)
            totals[1] += int(b_rows[0][1] or 0)
            totals[2] += int(b_rows[0][2] or 0)
        return (totals[0], totals[1], totals[2])

    b_sql = build_bronze_reconciliation_sql(
        spec, competitions=competitions, season_years=season_years
    )
    b_rows = _execute(conn, b_sql, fetch=True) or []
    if len(b_rows) != 1:
        raise RuntimeError(
            f"{spec.table_name}: bronze reconciliation returned {len(b_rows)} rows"
        )
    return (
        int(b_rows[0][0] or 0),
        int(b_rows[0][1] or 0),
        int(b_rows[0][2] or 0),
    )


def _reconcile_silver_table(
    conn: Any,
    spec: EspnSilverTable,
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> Tuple[int, int, int]:
    """Count ``(silver_rows, distinct_key_rows, null_key_or_ts_rows)`` with bounded Trino memory."""
    silver_fqn = f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}"
    if spec.fencing in _RECONCILE_PARTITION_CHUNKED_FENCING:
        parts = _discover_reconcile_partitions(
            conn, silver_fqn, competitions=competitions, season_years=season_years
        )
        if not parts:
            return (0, 0, 0)
        totals = [0, 0, 0]
        for i in range(0, len(parts), RECONCILE_DEEP_PARTITIONS_PER_BATCH):
            batch = parts[i : i + RECONCILE_DEEP_PARTITIONS_PER_BATCH]
            s_sql = build_silver_table_reconciliation_sql(spec, partitions=batch)
            s_rows = _execute(conn, s_sql, fetch=True) or []
            if len(s_rows) != 1:
                raise RuntimeError(
                    f"{spec.table_name}: silver reconciliation returned {len(s_rows)} rows"
                )
            totals[0] += int(s_rows[0][0] or 0)
            totals[1] += int(s_rows[0][1] or 0)
            totals[2] += int(s_rows[0][2] or 0)
        return (totals[0], totals[1], totals[2])

    if spec.table_name in _RECONCILE_YEAR_CHUNKED_TABLES:
        years = _discover_reconcile_years(
            conn, silver_fqn, competitions=competitions, season_years=season_years
        )
        if not years:
            return (0, 0, 0)
        totals = [0, 0, 0]
        for yr in years:
            s_sql = build_silver_table_reconciliation_sql(
                spec, competitions=competitions, season_years=(yr,)
            )
            s_rows = _execute(conn, s_sql, fetch=True) or []
            if len(s_rows) != 1:
                raise RuntimeError(
                    f"{spec.table_name}: silver reconciliation returned {len(s_rows)} rows"
                )
            totals[0] += int(s_rows[0][0] or 0)
            totals[1] += int(s_rows[0][1] or 0)
            totals[2] += int(s_rows[0][2] or 0)
        return (totals[0], totals[1], totals[2])

    s_sql = build_silver_table_reconciliation_sql(
        spec, competitions=competitions, season_years=season_years
    )
    s_rows = _execute(conn, s_sql, fetch=True) or []
    if len(s_rows) != 1:
        raise RuntimeError(
            f"{spec.table_name}: silver reconciliation returned {len(s_rows)} rows"
        )
    return (
        int(s_rows[0][0] or 0),
        int(s_rows[0][1] or 0),
        int(s_rows[0][2] or 0),
    )


def build_silver_reconciliation_sql(
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> str:
    """Build one ``UNION ALL`` query auditing row counts, PK uniqueness, and nulls across all 7 tables."""
    flt = scope_filter_sql(competitions, season_years)
    where_clause = f"\nWHERE 1 = 1{flt}" if flt else ""
    branches: List[str] = []
    for spec in ESPN_SILVER_TABLES:
        _validate_identifier(spec.table_name, "table")
        for col in spec.natural_key:
            _validate_identifier(col, "column")
        distinct_expr = _distinct_key_expr(spec.natural_key)
        null_expr = _null_key_or_ts_expr(spec.natural_key)
        branches.append(
            f"SELECT\n"
            f"    {_sql_str(spec.table_name)} AS table_name,\n"
            f"    COUNT(*) AS silver_rows,\n"
            f"    {distinct_expr} AS distinct_key_rows,\n"
            f"    {null_expr} AS null_key_or_ts_rows\n"
            f"FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.{spec.table_name}{where_clause}"
        )
    return "\nUNION ALL\n".join(branches)


def build_range_dq_sql(
    *,
    competitions: Sequence[str] = (),
    season_years: Sequence[int] = (),
) -> str:
    """Build one ``UNION ALL`` query checking percentage bounds, xG masking/signs, and played_final scores."""
    flt = scope_filter_sql(competitions, season_years)
    flt_p = scope_filter_sql(competitions, season_years, alias="p")
    flt_t = scope_filter_sql(competitions, season_years, alias="t")
    pct_cols = (
        "possession_pct",
        "pass_pct",
        "shot_pct",
        "cross_pct",
        "longball_pct",
        "tackle_pct",
    )
    pct_bad = " OR ".join(
        f"({col} IS NOT NULL AND NOT ({col} >= -{PCT_TOLERANCE} AND {col} <= {100.0 + PCT_TOLERANCE}))"
        for col in pct_cols
    )
    xg_key_sql = (
        "("
        "regexp_replace(LOWER(stat_name), '[^a-z]', '') IN ('xg', 'xa', 'xgot') "
        "OR regexp_replace(LOWER(stat_name), '[^a-z]', '') LIKE 'expectedgoals%' "
        "OR regexp_replace(LOWER(stat_name), '[^a-z]', '') LIKE 'expectedassists%'"
        ")"
    )
    xg_nonneg_key_sql = (
        "regexp_replace(LOWER(stat_name), '[^a-z]', '') IN "
        "('xg', 'xgot', 'expectedgoals', 'expectedgoalsontarget')"
    )
    return f"""SELECT
    'espn_match_teams_pct_range' AS check_name,
    COALESCE(SUM(CASE WHEN {pct_bad} THEN 1 ELSE 0 END), 0) AS violation_count
FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.espn_match_teams
WHERE 1 = 1{flt}
UNION ALL
SELECT
    'espn_match_plays_xg_negative' AS check_name,
    COALESCE(SUM(CASE WHEN
        (xg IS NOT NULL AND NOT (xg >= 0.0))
        OR (xgot IS NOT NULL AND NOT (xgot >= 0.0))
    THEN 1 ELSE 0 END), 0) AS violation_count
FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.espn_match_plays
WHERE 1 = 1{flt}
UNION ALL
SELECT
    'espn_match_plays_xg_unmasked' AS check_name,
    COALESCE(SUM(CASE WHEN
        COALESCE(t.match_has_xg, FALSE) IS DISTINCT FROM TRUE
        AND (p.xg IS NOT NULL OR p.xgot IS NOT NULL)
    THEN 1 ELSE 0 END), 0) AS violation_count
FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.espn_match_plays p
LEFT JOIN (
    SELECT
        t.competition_slug,
        t.season_year,
        t.event_id,
        BOOL_OR(COALESCE(t.deep_has_xg, FALSE)) AS match_has_xg
    FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.espn_match_teams t
    WHERE 1 = 1{flt_t}
    GROUP BY t.competition_slug, t.season_year, t.event_id
) t
    ON t.competition_slug = p.competition_slug
   AND t.season_year = p.season_year
   AND t.event_id = p.event_id
WHERE 1 = 1{flt_p}
UNION ALL
SELECT
    'espn_match_team_deep_stats_xg_dq' AS check_name,
    COALESCE(SUM(CASE WHEN
        (has_xg IS DISTINCT FROM TRUE AND {xg_key_sql} AND stat_value IS NOT NULL)
        OR ({xg_nonneg_key_sql} AND stat_value IS NOT NULL AND NOT (stat_value >= 0.0))
    THEN 1 ELSE 0 END), 0) AS violation_count
FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.espn_match_team_deep_stats
WHERE 1 = 1{flt}
UNION ALL
SELECT
    'espn_match_player_deep_stats_xg_dq' AS check_name,
    COALESCE(SUM(CASE WHEN
        (has_xg IS DISTINCT FROM TRUE AND {xg_key_sql} AND stat_value IS NOT NULL)
        OR ({xg_nonneg_key_sql} AND stat_value IS NOT NULL AND NOT (stat_value >= 0.0))
    THEN 1 ELSE 0 END), 0) AS violation_count
FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.espn_match_player_deep_stats
WHERE 1 = 1{flt}
UNION ALL
SELECT
    'espn_matches_played_final_score' AS check_name,
    COALESCE(SUM(CASE WHEN
        played_final = TRUE
        AND (home_score IS NULL OR away_score IS NULL OR home_score < 0 OR away_score < 0)
    THEN 1 ELSE 0 END), 0) AS violation_count
FROM {SILVER_CATALOG}.{SILVER_SCHEMA}.espn_matches
WHERE 1 = 1{flt}""".strip()


EXPECTED_RANGE_DQ_CHECKS: Tuple[str, ...] = (
    "espn_match_teams_pct_range",
    "espn_match_plays_xg_negative",
    "espn_match_plays_xg_unmasked",
    "espn_match_team_deep_stats_xg_dq",
    "espn_match_player_deep_stats_xg_dq",
    "espn_matches_played_final_score",
)


def reconcile_espn_silver_with_bronze(**context: Any) -> Dict[str, Any]:
    """Verify 100% Silver/fenced-Bronze key parity, uniqueness, non-nulls, and range DQ."""
    params = context.get("params") or {}
    competitions = normalize_competitions(params.get("competitions"))
    season_years = normalize_season_years(params.get("season_years"))

    chunked_specs = tuple(
        spec
        for spec in ESPN_SILVER_TABLES
        if spec.fencing in _RECONCILE_PARTITION_CHUNKED_FENCING
        or spec.table_name in _RECONCILE_YEAR_CHUNKED_TABLES
    )
    null_part_sql = build_silver_null_partition_sql(
        chunked_specs, competitions=competitions, season_years=season_years
    )
    range_sql = build_range_dq_sql(
        competitions=competitions, season_years=season_years
    )

    bronze_map: Dict[str, Tuple[int, int, int]] = {}
    silver_map: Dict[str, Tuple[int, int, int]] = {}
    conn = _open_trino_connection()
    try:
        for spec in ESPN_SILVER_TABLES:
            bronze_map[spec.table_name] = _reconcile_bronze_table(
                conn, spec, competitions=competitions, season_years=season_years
            )
        for spec in ESPN_SILVER_TABLES:
            silver_map[spec.table_name] = _reconcile_silver_table(
                conn, spec, competitions=competitions, season_years=season_years
            )
        null_part_rows = _execute(conn, null_part_sql, fetch=True) or []
        range_rows = _execute(conn, range_sql, fetch=True) or []
    finally:
        conn.close()

    expected_chunked = {spec.table_name for spec in chunked_specs}
    problems: List[str] = []

    null_part_seen: set[str] = set()
    for row in null_part_rows:
        name = str(row[0])
        if name in null_part_seen:
            problems.append(f"{name}: duplicate row in silver null-partition check")
        null_part_seen.add(name)
        if name not in expected_chunked:
            problems.append(f"unexpected silver null-partition table: {name}")
            continue
        null_rows = int(row[1] or 0)
        if null_rows > 0:
            s_rows, d_keys, null_keys = silver_map[name]
            silver_map[name] = (s_rows + null_rows, d_keys, null_keys + null_rows)
    missing_null_part = sorted(expected_chunked - null_part_seen)
    if missing_null_part:
        problems.append(f"missing from silver null-partition check: {missing_null_part}")

    report: Dict[str, Dict[str, int]] = {}
    for spec in ESPN_SILVER_TABLES:
        table_name = spec.table_name
        if table_name not in bronze_map:
            problems.append(f"{table_name}: missing from bronze reconciliation result")
            continue
        if table_name not in silver_map:
            problems.append(f"{table_name}: missing from silver reconciliation result")
            continue

        raw_bronze_keys, fenced_bronze_keys, in_flight_keys = bronze_map[table_name]
        silver_count, distinct_keys, null_keys_or_ts = silver_map[table_name]
        report[table_name] = {
            "silver_rows": silver_count,
            "distinct_key_rows": distinct_keys,
            "null_key_or_ts_rows": null_keys_or_ts,
            "raw_bronze_keys": raw_bronze_keys,
            "fenced_bronze_keys": fenced_bronze_keys,
            "in_flight_unfenced_keys": in_flight_keys,
        }

        logger.info(
            "ESPN Silver reconcile %s: silver_keys=%d fenced_bronze_keys=%d "
            "raw_bronze_keys=%d in_flight_unfenced_keys=%d",
            table_name,
            distinct_keys,
            fenced_bronze_keys,
            raw_bronze_keys,
            in_flight_keys,
        )

        if in_flight_keys < 0 or (raw_bronze_keys - fenced_bronze_keys) != in_flight_keys:
            problems.append(
                f"{table_name}: inconsistent Bronze fencing delta "
                f"(raw={raw_bronze_keys}, fenced={fenced_bronze_keys}, "
                f"in_flight={in_flight_keys})"
            )
        if spec.is_anchor and silver_count <= 0:
            problems.append(f"{table_name}: anchor silver table has 0 rows (expected > 0)")
        if distinct_keys != silver_count:
            problems.append(
                f"{table_name}: duplicate natural keys detected "
                f"(silver_rows={silver_count}, distinct_key_rows={distinct_keys})"
            )
        if null_keys_or_ts > 0:
            problems.append(
                f"{table_name}: {null_keys_or_ts} row(s) with NULL natural key or _silver_created_at"
            )
        if distinct_keys != fenced_bronze_keys:
            problems.append(
                f"{table_name}: silver_keys={distinct_keys} != "
                f"fenced_bronze_keys={fenced_bronze_keys} "
                f"(raw_bronze_keys={raw_bronze_keys}, in_flight_unfenced_keys={in_flight_keys})"
            )

    range_map: Dict[str, int] = {}
    for row in range_rows:
        check_name = str(row[0])
        if check_name in range_map:
            problems.append(f"{check_name}: duplicate row in range DQ result")
        range_map[check_name] = int(row[1] or 0)

    unexpected_dq = sorted(set(range_map) - set(EXPECTED_RANGE_DQ_CHECKS))
    if unexpected_dq:
        problems.append(f"unexpected range DQ checks: {unexpected_dq}")

    for check_name in EXPECTED_RANGE_DQ_CHECKS:
        if check_name not in range_map:
            problems.append(f"{check_name}: missing from range DQ result")
            continue
        violations = range_map[check_name]
        if violations > 0:
            problems.append(f"range DQ {check_name}: {violations} violation(s)")

    logger.info(
        "ESPN Silver reconciliation summary: tables=%s range_dq=%s",
        report,
        range_map,
    )
    if problems:
        _raise_task_error(
            "ESPN Silver reconciliation failed: " + "; ".join(problems)
        )

    return {
        "status": "success",
        "competitions": list(competitions),
        "season_years": list(season_years),
        "tables": report,
        "range_dq": range_map,
    }
