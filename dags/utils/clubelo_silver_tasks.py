"""Task callables and reconciliation checks for ClubElo Silver (#2044, epic #2040).

Kept free of top-level ``airflow`` and ``scrapers`` imports so standalone unit
tests and offline compatibility checks can import this module without Airflow
or scraper dependencies installed.

All Trino queries authenticate as ``src_clubelo`` using
``TRINO_SRC_CLUBELO_PASSWORD`` (#2132) — never as the shared ``airflow`` user.
"""

from __future__ import annotations

import logging
import os
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterator, Sequence, Tuple

logger = logging.getLogger(__name__)

_TRINO_ENV_LOCK = threading.Lock()

CLUBELO_TRINO_USER = "src_clubelo"
CLUBELO_TRINO_PASSWORD_ENV = "TRINO_SRC_CLUBELO_PASSWORD"
CLUBELO_TRINO_SOURCE = "clubelo:silver"

# Same baseline as scrapers/clubelo/daily.py and dags/utils/clubelo_tasks.py.
EXPECTED_CLUBS = 1741
MIN_COMPLETENESS = 0.95
DEFAULT_MAX_RATING_AGE_DAYS = 1


@dataclass(frozen=True)
class ClubEloSilverTable:
    """Declarative mapping of one ClubElo Silver table in the core schema."""

    task_id: str
    sql_file: str
    table_name: str
    natural_key: Tuple[str, ...]
    bronze_source: str


# Ordered specification of all 6 ClubElo Silver tables (configs/medallion/clubelo_silver/core_schema.yaml).
CLUBELO_SILVER_TABLES: Tuple[ClubEloSilverTable, ...] = (
    ClubEloSilverTable(
        task_id="club_rating_daily",
        sql_file="dags/sql/silver/clubelo_club_rating_daily.sql",
        table_name="clubelo_club_rating_daily",
        natural_key=("rating_date", "club_key"),
        bronze_source="clubelo_rank_snapshot",
    ),
    ClubEloSilverTable(
        task_id="club",
        sql_file="dags/sql/silver/clubelo_club.sql",
        table_name="clubelo_club",
        natural_key=("club_key",),
        bronze_source="clubelo_rank_snapshot",
    ),
    ClubEloSilverTable(
        task_id="club_elo_history",
        sql_file="dags/sql/silver/clubelo_club_elo_history.sql",
        table_name="clubelo_club_elo_history",
        natural_key=("slug", "point_date"),
        bronze_source="clubelo_club_elo_point",
    ),
    ClubEloSilverTable(
        task_id="club_match",
        sql_file="dags/sql/silver/clubelo_club_match.sql",
        table_name="clubelo_club_match",
        natural_key=("slug", "row_seq"),
        bronze_source="clubelo_club_match",
    ),
    ClubEloSilverTable(
        task_id="result",
        sql_file="dags/sql/silver/clubelo_result.sql",
        table_name="clubelo_result",
        natural_key=("match_date", "home_key", "away_key"),
        bronze_source="clubelo_result",
    ),
    ClubEloSilverTable(
        task_id="fixture",
        sql_file="dags/sql/silver/clubelo_fixture.sql",
        table_name="clubelo_fixture",
        natural_key=("rating_date", "game_id"),
        bronze_source="clubelo_fixture",
    ),
)

_BRONZE_READINESS_SQL = """
SELECT rating_date, COUNT(DISTINCT club_key) AS club_count
FROM iceberg.bronze.clubelo_rank_snapshot
WHERE rating_date IS NOT NULL
  AND club_key IS NOT NULL
GROUP BY rating_date
ORDER BY rating_date DESC
LIMIT 2
""".strip()

_BRONZE_SOURCES_NONEMPTY_SQL = """
WITH manifest_done AS (
    SELECT DISTINCT slug, _batch_id
    FROM iceberg.bronze.clubelo_history_manifest
    WHERE status = 'done'
      AND slug IS NOT NULL
      AND _batch_id IS NOT NULL
),
manifest_latest AS (
    SELECT slug, _batch_id
    FROM (
        SELECT
            slug, _batch_id,
            ROW_NUMBER() OVER (
                PARTITION BY slug
                ORDER BY captured_rating_date DESC NULLS LAST,
                    fetched_at DESC NULLS LAST,
                    _ingested_at DESC,
                    _batch_id DESC
            ) AS rn
        FROM iceberg.bronze.clubelo_history_manifest
        WHERE status = 'done'
          AND slug IS NOT NULL
          AND _batch_id IS NOT NULL
    ) m
    WHERE rn = 1
)
SELECT
    'clubelo_club_elo_history' AS table_name,
    EXISTS (
        SELECT 1
        FROM iceberg.bronze.clubelo_club_elo_point p
        INNER JOIN manifest_done m
            ON m.slug = p.slug
           AND m._batch_id = p._batch_id
        WHERE p.slug IS NOT NULL
          AND p.point_date IS NOT NULL
    ) AS has_rows
UNION ALL
SELECT
    'clubelo_club_match' AS table_name,
    EXISTS (
        SELECT 1
        FROM iceberg.bronze.clubelo_club_match c
        INNER JOIN manifest_latest m
            ON m.slug = c.slug
           AND m._batch_id = c._batch_id
        WHERE c.slug IS NOT NULL
          AND c.row_seq IS NOT NULL
    ) AS has_rows
UNION ALL
SELECT
    'clubelo_result' AS table_name,
    EXISTS (
        SELECT 1
        FROM iceberg.bronze.clubelo_result
        WHERE match_date IS NOT NULL
          AND home_key IS NOT NULL
          AND away_key IS NOT NULL
    ) AS has_rows
UNION ALL
SELECT
    'clubelo_fixture' AS table_name,
    EXISTS (
        SELECT 1
        FROM iceberg.bronze.clubelo_fixture
        WHERE rating_date IS NOT NULL
          AND game_id IS NOT NULL
    ) AS has_rows
""".strip()

_SECONDARY_SILVER_TABLES: Tuple[str, ...] = (
    "clubelo_club_elo_history",
    "clubelo_club_match",
    "clubelo_result",
    "clubelo_fixture",
)


def clubelo_silver_password() -> str:
    """Return the dedicated ``src_clubelo`` Trino password or fail closed."""
    password = os.environ.get(CLUBELO_TRINO_PASSWORD_ENV)
    if not password:
        raise RuntimeError(
            f"ClubElo Silver requires a nonempty {CLUBELO_TRINO_PASSWORD_ENV}"
        )
    return password


def _open_trino_connection(catalog: str = "iceberg"):
    """Open an HTTPS Trino connection authenticated as ``src_clubelo``."""
    import trino

    password = clubelo_silver_password()
    return trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8443")),
        user=CLUBELO_TRINO_USER,
        catalog=catalog,
        http_scheme="https",
        auth=trino.auth.BasicAuthentication(CLUBELO_TRINO_USER, password),
        verify=False,
        source=CLUBELO_TRINO_SOURCE,
        session_properties={"enable_dynamic_filtering": "false"},
    )


@contextmanager
def _clubelo_trino_env() -> Iterator[None]:
    """Scope ``TRINO_USER`` / ``TRINO_PASSWORD`` to ``src_clubelo`` for shared runners.

    ``dags/utils/silver_tasks.py`` is pinned in the shared scheduler's runtime
    contract lock and reads ``TRINO_USER`` / ``TRINO_PASSWORD`` from ``os.environ``.
    Validating ``TRINO_SRC_CLUBELO_PASSWORD`` up front fails closed before any
    connection attempt without mutating process-global ``os.environ``.
    """
    clubelo_silver_password()
    yield


def _fetch_all(conn, sql: str):
    """Execute a read-only SQL query and return all rows."""
    from utils.silver_tasks import _execute

    return _execute(conn, sql, fetch=True) or []


def _coerce_date(value: Any) -> date:
    """Convert a Trino DATE / datetime / ISO string to ``datetime.date``."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return date.fromisoformat(value.strip()[:10])
    raise ValueError(f"Unsupported date value: {value!r}")


def _reference_utc_date(context: Dict[str, Any]) -> date:
    """Derive the reference UTC date from Airflow context or current UTC clock."""
    for key in ("data_interval_end", "logical_date"):
        candidate = context.get(key)
        if isinstance(candidate, datetime):
            if candidate.tzinfo is not None:
                return candidate.astimezone(timezone.utc).date()
            return candidate.date()
        if isinstance(candidate, date):
            return candidate
    return datetime.now(timezone.utc).date()


def _raise_task_error(message: str) -> None:
    """Raise ``AirflowException`` inside Airflow, or ``RuntimeError`` standalone."""
    try:
        from airflow.exceptions import AirflowException
    except ImportError:
        raise RuntimeError(message)
    raise AirflowException(message)


def check_bronze_ready(**context: Any) -> bool:
    """ShortCircuit gate: proceed only when Bronze has a fresh, complete rating date.

    Checks ``iceberg.bronze.clubelo_rank_snapshot`` (single read-only query as
    ``src_clubelo``):
      1. At least one valid ``rating_date`` exists.
      2. Freshness: ``latest_date >= ref_utc_date - max_rating_age_days``
         (bypassed only when manual param ``force_rebuild=True``).
      3. Absolute completeness floor: ``latest_clubs >= 95%`` of ``EXPECTED_CLUBS``.
      4. Relative completeness: when a previous ``rating_date`` exists,
         ``latest_clubs >= 95%`` of the previous date's distinct club count.

    Returning ``False`` skips all downstream Silver rebuild tasks so yesterday's
    Silver remains untouched. Trino / connectivity errors propagate as failures.
    """
    params = context.get("params") or {}
    force_rebuild = params.get("force_rebuild") is True
    max_age = params.get("max_rating_age_days", DEFAULT_MAX_RATING_AGE_DAYS)
    if isinstance(max_age, bool) or not isinstance(max_age, int) or max_age < 0:
        raise ValueError(
            f"max_rating_age_days must be a non-negative integer, got {max_age!r}"
        )

    conn = _open_trino_connection()
    try:
        rows = _fetch_all(conn, _BRONZE_READINESS_SQL)
        if not rows:
            logger.warning(
                "ClubElo Silver gate SKIP: bronze.clubelo_rank_snapshot has no valid rating dates"
            )
            return False

        latest_date = _coerce_date(rows[0][0])
        latest_clubs = int(rows[0][1])
        prev_date = _coerce_date(rows[1][0]) if len(rows) > 1 else None
        prev_clubs = int(rows[1][1]) if len(rows) > 1 else None

        ref_date = _reference_utc_date(context)
        min_fresh_date = ref_date - timedelta(days=max_age)
        if not force_rebuild and latest_date < min_fresh_date:
            logger.warning(
                "ClubElo Silver gate SKIP: latest rating_date=%s is stale "
                "(ref_utc_date=%s, max_rating_age_days=%d, min_fresh_date=%s)",
                latest_date,
                ref_date,
                max_age,
                min_fresh_date,
            )
            return False

        min_absolute = MIN_COMPLETENESS * EXPECTED_CLUBS
        if latest_clubs < min_absolute:
            logger.warning(
                "ClubElo Silver gate SKIP: latest rating_date=%s has %d clubs "
                "(< %.0f%% of expected %d = %.2f)",
                latest_date,
                latest_clubs,
                MIN_COMPLETENESS * 100,
                EXPECTED_CLUBS,
                min_absolute,
            )
            return False

        if prev_clubs is not None and prev_clubs > 0:
            min_relative = MIN_COMPLETENESS * prev_clubs
            if latest_clubs < min_relative:
                logger.warning(
                    "ClubElo Silver gate SKIP: latest rating_date=%s has %d clubs "
                    "(< %.0f%% of previous %s count %d = %.2f)",
                    latest_date,
                    latest_clubs,
                    MIN_COMPLETENESS * 100,
                    prev_date,
                    prev_clubs,
                    min_relative,
                )
                return False

        # Pre-flight non-empty check on the remaining 4 Bronze inputs before any
        # CREATE OR REPLACE runs, so an empty Bronze source cannot wipe Silver.
        source_rows = _fetch_all(conn, _BRONZE_SOURCES_NONEMPTY_SQL)
        source_ready = {str(row[0]): bool(row[1]) for row in source_rows}
        empty_sources = [
            name for name in _SECONDARY_SILVER_TABLES if not source_ready.get(name, False)
        ]
        if empty_sources:
            logger.warning(
                "ClubElo Silver gate SKIP: Bronze source(s) have no valid rows: %s",
                empty_sources,
            )
            return False

        allow_row_shrink = params.get("allow_row_shrink") is True
        if not allow_row_shrink:
            active_counts = _read_active_silver_counts(conn)
            if any(cnt > 0 for cnt in active_counts.values()):
                bronze_recon_rows = _fetch_all(conn, build_bronze_reconciliation_sql())
                expected_bronze_map = {
                    str(row[0]): int(row[1]) for row in bronze_recon_rows
                }
                shrink_problems = evaluate_silver_row_shrink(
                    expected_bronze_map,
                    active_counts,
                )
                if shrink_problems:
                    logger.warning(
                        "ClubElo Silver gate SKIP: Bronze shrink below %.0f%% of "
                        "active Silver: %s",
                        MIN_COMPLETENESS * 100,
                        "; ".join(shrink_problems),
                    )
                    return False
    finally:
        conn.close()

    logger.info(
        "ClubElo Silver gate PASS: latest_date=%s clubs=%d prev_date=%s prev_clubs=%s "
        "ref_utc_date=%s force_rebuild=%s",
        latest_date,
        latest_clubs,
        prev_date,
        prev_clubs,
        ref_date,
        force_rebuild,
    )
    return True


def run_clubelo_silver_transform(
    sql_file: str,
    table_name: str,
    **context: Any,
) -> Dict[str, Any]:
    """Materialize one unpartitioned ClubElo Silver table via ``run_silver_transform``."""
    from utils.silver_tasks import run_silver_transform

    password = clubelo_silver_password()
    return run_silver_transform(
        sql_file=sql_file,
        table_name=table_name,
        schema="silver",
        catalog="iceberg",
        partition_columns=[],
        add_timestamp=True,
        trino_user=CLUBELO_TRINO_USER,
        trino_password=password,
        trino_source=CLUBELO_TRINO_SOURCE,
    )


def build_bronze_reconciliation_sql() -> str:
    """Build one ``UNION ALL`` query for expected (fenced/deduped) & raw Bronze counts.

    Expected counts match the exact non-null natural-key, deduplication, and
    manifest ``status='done'`` fencing semantics of ``dags/sql/silver/clubelo_*.sql``.
    Raw counts are returned alongside so any fencing/dedup delta is logged clearly.
    """
    return """
WITH manifest_done AS (
    SELECT DISTINCT slug, _batch_id
    FROM iceberg.bronze.clubelo_history_manifest
    WHERE status = 'done'
      AND slug IS NOT NULL
      AND _batch_id IS NOT NULL
),
manifest_latest AS (
    SELECT slug, _batch_id
    FROM (
        SELECT
            slug, _batch_id,
            ROW_NUMBER() OVER (
                PARTITION BY slug
                ORDER BY captured_rating_date DESC NULLS LAST,
                    fetched_at DESC NULLS LAST,
                    _ingested_at DESC,
                    _batch_id DESC
            ) AS rn
        FROM iceberg.bronze.clubelo_history_manifest
        WHERE status = 'done'
          AND slug IS NOT NULL
          AND _batch_id IS NOT NULL
    ) m
    WHERE rn = 1
)
SELECT
    'clubelo_club_rating_daily' AS table_name,
    (
        SELECT COUNT(*)
        FROM (
            SELECT DISTINCT rating_date, club_key
            FROM iceberg.bronze.clubelo_rank_snapshot
            WHERE rating_date IS NOT NULL
              AND club_key IS NOT NULL
        ) t
    ) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.clubelo_rank_snapshot) AS raw_rows
UNION ALL
SELECT
    'clubelo_club' AS table_name,
    (
        SELECT COUNT(DISTINCT club_key)
        FROM iceberg.bronze.clubelo_rank_snapshot
        WHERE rating_date IS NOT NULL
          AND club_key IS NOT NULL
    ) AS expected_rows,
    (
        SELECT COUNT(DISTINCT club_key)
        FROM iceberg.bronze.clubelo_rank_snapshot
    ) AS raw_rows
UNION ALL
SELECT
    'clubelo_club_elo_history' AS table_name,
    (
        SELECT COUNT(*)
        FROM (
            SELECT DISTINCT p.slug, p.point_date
            FROM iceberg.bronze.clubelo_club_elo_point p
            INNER JOIN manifest_done m
                ON m.slug = p.slug
               AND m._batch_id = p._batch_id
            WHERE p.slug IS NOT NULL
              AND p.point_date IS NOT NULL
        ) t
    ) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.clubelo_club_elo_point) AS raw_rows
UNION ALL
SELECT
    'clubelo_club_match' AS table_name,
    (
        SELECT COUNT(*)
        FROM (
            SELECT DISTINCT c.slug, c.row_seq
            FROM iceberg.bronze.clubelo_club_match c
            INNER JOIN manifest_latest m
                ON m.slug = c.slug
               AND m._batch_id = c._batch_id
            WHERE c.slug IS NOT NULL
              AND c.row_seq IS NOT NULL
        ) t
    ) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.clubelo_club_match) AS raw_rows
UNION ALL
SELECT
    'clubelo_result' AS table_name,
    (
        SELECT COUNT(*)
        FROM (
            SELECT DISTINCT match_date, home_key, away_key
            FROM iceberg.bronze.clubelo_result
            WHERE match_date IS NOT NULL
              AND home_key IS NOT NULL
              AND away_key IS NOT NULL
        ) t
    ) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.clubelo_result) AS raw_rows
UNION ALL
SELECT
    'clubelo_fixture' AS table_name,
    (
        SELECT COUNT(*)
        FROM (
            SELECT DISTINCT rating_date, game_id
            FROM iceberg.bronze.clubelo_fixture
            WHERE rating_date IS NOT NULL
              AND game_id IS NOT NULL
        ) t
    ) AS expected_rows,
    (SELECT COUNT(*) FROM iceberg.bronze.clubelo_fixture) AS raw_rows
""".strip()


def _distinct_key_expr(natural_key: Sequence[str]) -> str:
    if len(natural_key) == 1:
        return f"COUNT(DISTINCT {natural_key[0]})"
    cols = ", ".join(natural_key)
    return f"COUNT(DISTINCT ROW({cols}))"


def _null_key_or_ts_expr(natural_key: Sequence[str]) -> str:
    checks = " OR ".join(f"{col} IS NULL" for col in natural_key)
    return (
        f"COALESCE(SUM(CASE WHEN {checks} OR _silver_created_at IS NULL "
        f"THEN 1 ELSE 0 END), 0)"
    )


def build_silver_reconciliation_sql() -> str:
    """Build one ``UNION ALL`` query auditing row counts, PK uniqueness, and nulls."""
    from utils.silver_tasks import _validate_identifier

    branches = []
    for spec in CLUBELO_SILVER_TABLES:
        _validate_identifier(spec.table_name, "table")
        for col in spec.natural_key:
            _validate_identifier(col, "column")
        distinct_expr = _distinct_key_expr(spec.natural_key)
        null_expr = _null_key_or_ts_expr(spec.natural_key)
        branches.append(
            f"SELECT\n"
            f"    '{spec.table_name}' AS table_name,\n"
            f"    COUNT(*) AS silver_rows,\n"
            f"    {distinct_expr} AS distinct_key_rows,\n"
            f"    {null_expr} AS null_key_or_ts_rows\n"
            f"FROM iceberg.silver.{spec.table_name}"
        )
    return "\nUNION ALL\n".join(branches)


def build_active_silver_counts_sql(table_names: Sequence[str]) -> str:
    """Build one ``UNION ALL`` query counting rows in currently active Silver tables."""
    from utils.silver_tasks import _validate_identifier

    branches = []
    for table_name in table_names:
        _validate_identifier(table_name, "table")
        branches.append(
            f"SELECT '{table_name}' AS table_name, COUNT(*) AS active_rows "
            f"FROM iceberg.silver.{table_name}"
        )
    return "\nUNION ALL\n".join(branches)


def _read_active_silver_counts(conn) -> Dict[str, int]:
    """Return current active ``iceberg.silver.clubelo_*`` row counts for existing tables."""
    declared = [spec.table_name for spec in CLUBELO_SILVER_TABLES]
    declared_set = set(declared)
    existing_rows = _fetch_all(conn, "SHOW TABLES FROM iceberg.silver LIKE 'clubelo_%'")
    present = {str(row[0]) for row in existing_rows if row and row[0] is not None}
    existing = [name for name in declared if name in present and name in declared_set]
    if not existing:
        return {}
    count_rows = _fetch_all(conn, build_active_silver_counts_sql(existing))
    return {str(row[0]): int(row[1]) for row in count_rows}


def evaluate_silver_row_shrink(
    candidate_counts: Dict[str, int],
    active_counts: Dict[str, int],
    *,
    min_completeness: float = MIN_COMPLETENESS,
) -> list[str]:
    """Enforce ``>= 95%`` row-shrink completeness across all 6 ClubElo Silver tables."""
    violations: list[str] = []
    for spec in CLUBELO_SILVER_TABLES:
        active_rows = int(active_counts.get(spec.table_name, 0) or 0)
        if active_rows <= 0:
            continue
        candidate_rows = int(candidate_counts.get(spec.table_name, 0) or 0)
        min_allowed = min_completeness * active_rows
        if candidate_rows < min_allowed:
            violations.append(
                f"{spec.table_name}: rows={candidate_rows} < "
                f"{min_completeness * 100:.0f}% of active silver "
                f"({active_rows} rows, min={min_allowed:.2f})"
            )
    return violations


def reconcile_silver_with_bronze(
    active_silver_rows: Dict[str, int] | None = None,
    *,
    allow_row_shrink: bool | None = None,
    **context: Any,
) -> Dict[str, Any]:
    """Verify exact Silver vs Bronze parity across all 6 ClubElo tables.

    Fails the task on any count mismatch, zero-row table, duplicate natural key,
    NULL natural key / ``_silver_created_at``, missing table row, or ``< 95%``
    shrink against an active Silver baseline (unless ``allow_row_shrink=True``).
    """
    params = context.get("params") or {}
    effective_allow_shrink = (
        bool(allow_row_shrink)
        if allow_row_shrink is not None
        else (params.get("allow_row_shrink") is True)
    )
    baseline_silver = (
        active_silver_rows
        if active_silver_rows is not None
        else params.get("active_silver_rows")
    )

    expected_tables = tuple(spec.table_name for spec in CLUBELO_SILVER_TABLES)
    bronze_sql = build_bronze_reconciliation_sql()
    silver_sql = build_silver_reconciliation_sql()

    conn = _open_trino_connection()
    try:
        bronze_rows = _fetch_all(conn, bronze_sql)
        silver_rows = _fetch_all(conn, silver_sql)
    finally:
        conn.close()

    bronze_map: Dict[str, Tuple[int, int]] = {}
    problems = []
    for row in bronze_rows:
        name = str(row[0])
        if name in bronze_map:
            problems.append(f"{name}: duplicate row in bronze reconciliation result")
        bronze_map[name] = (int(row[1]), int(row[2]))

    silver_map: Dict[str, Tuple[int, int, int]] = {}
    for row in silver_rows:
        name = str(row[0])
        if name in silver_map:
            problems.append(f"{name}: duplicate row in silver reconciliation result")
        silver_map[name] = (int(row[1]), int(row[2]), int(row[3]))

    unexpected_bronze = sorted(set(bronze_map) - set(expected_tables))
    unexpected_silver = sorted(set(silver_map) - set(expected_tables))
    if unexpected_bronze:
        problems.append(f"unexpected bronze tables: {unexpected_bronze}")
    if unexpected_silver:
        problems.append(f"unexpected silver tables: {unexpected_silver}")

    report: Dict[str, Dict[str, int]] = {}
    for table_name in expected_tables:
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
        if isinstance(baseline_silver, dict) and table_name in baseline_silver:
            report[table_name]["active_silver_rows"] = int(baseline_silver[table_name])

        if raw_bronze != expected_bronze:
            logger.info(
                "ClubElo Silver reconcile %s: raw_bronze=%d vs expected_bronze=%d "
                "(delta=%d from fencing/dedup)",
                table_name,
                raw_bronze,
                expected_bronze,
                raw_bronze - expected_bronze,
            )

        if silver_count <= 0:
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

    if isinstance(baseline_silver, dict) and not effective_allow_shrink:
        candidate_silver_counts = {
            name: vals[0] for name, vals in silver_map.items()
        }
        problems.extend(
            evaluate_silver_row_shrink(
                candidate_silver_counts,
                {str(k): int(v) for k, v in baseline_silver.items()},
            )
        )

    logger.info("ClubElo Silver reconciliation summary: %s", report)
    if problems:
        _raise_task_error(
            "ClubElo Silver reconciliation failed: " + "; ".join(problems)
        )

    return {"status": "success", "tables": report}
