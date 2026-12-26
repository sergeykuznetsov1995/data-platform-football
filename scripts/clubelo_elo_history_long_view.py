#!/usr/bin/env python3
"""Manage and verify the lightweight ClubElo long-history virtual VIEW (#2875).

Creates/refreshes only the virtual Trino SQL view:

    iceberg.silver.clubelo_elo_history_long

Invariants:
  - No physical Iceberg table is ever created and no data is copied on disk.
  - The 6 existing core ``silver.clubelo_*`` tables remain untouched (BASE TABLE,
    ``model_version = 'web-2026'``).
  - ``render`` and ``apply --dry-run`` run completely offline.

Usage:
    python scripts/clubelo_elo_history_long_view.py render
    python scripts/clubelo_elo_history_long_view.py apply --dry-run
    python scripts/clubelo_elo_history_long_view.py apply
    python scripts/clubelo_elo_history_long_view.py verify
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import os
import re
import sys
import warnings
from pathlib import Path
from typing import Any, Sequence

warnings.filterwarnings("ignore", message="Unverified HTTPS request")

CATALOG = "iceberg"
SCHEMA = "silver"
VIEW_NAME = "clubelo_elo_history_long"
FULL_VIEW = f"{CATALOG}.{SCHEMA}.{VIEW_NAME}"
SQL_PATH = (
    Path(__file__).resolve().parents[1]
    / "dags"
    / "sql"
    / "views"
    / "clubelo_elo_history_long.sql"
)

EXPECTED_FIRST_DATE = dt.date(2000, 7, 1)
EXPECTED_MIN_LATEST_DATE = dt.date(2026, 12, 1)
EXPECTED_MODEL_VERSIONS = ("api-legacy", "web-2026")
CORE_SILVER_TABLES = (
    "clubelo_club_rating_daily",
    "clubelo_club",
    "clubelo_club_elo_history",
    "clubelo_club_match",
    "clubelo_result",
    "clubelo_fixture",
)
SPOT_CHECK_CLUBS = ("Bayern", "atletico", "Sporting", "Gladbach", "Forest", "Swansea")

_COMMENT_LINE_RE = re.compile(r"--[^\n]*")
_COMMENT_BLOCK_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_FORBIDDEN_SQL_RE = re.compile(
    r"\b(?:CREATE\s+TABLE|INSERT\s+INTO|MERGE\s+INTO|DELETE\s+FROM|UPDATE\s+|DROP\s+|ALTER\s+)\b",
    re.IGNORECASE,
)


def _strip_sql_comments(sql: str) -> str:
    text = _COMMENT_BLOCK_RE.sub(" ", sql)
    return _COMMENT_LINE_RE.sub(" ", text)


def load_view_select_sql(sql_path: Path = SQL_PATH) -> str:
    """Read and validate the pure-SELECT view definition."""
    raw = Path(sql_path).read_text(encoding="utf-8").strip()
    if raw.endswith(";"):
        raw = raw[:-1].rstrip()
    if not raw:
        raise ValueError(f"{sql_path}: SQL file is empty")
    stripped = _strip_sql_comments(raw).strip()
    forbidden = _FORBIDDEN_SQL_RE.search(stripped)
    if forbidden:
        raise ValueError(
            f"{sql_path}: forbidden DDL/DML token {forbidden.group(0)!r} in virtual view SQL"
        )
    upper = stripped.upper()
    if not (upper.startswith("WITH ") or upper.startswith("SELECT ")):
        raise ValueError(f"{sql_path}: view SQL must start with WITH or SELECT")
    return raw


def build_create_view_ddl(sql_path: Path = SQL_PATH) -> str:
    """Render ``CREATE OR REPLACE VIEW iceberg.silver.clubelo_elo_history_long AS ...``."""
    select_sql = load_view_select_sql(sql_path)
    return f"CREATE OR REPLACE VIEW {FULL_VIEW} AS\n{select_sql}"


def _connect():
    repo_root = os.fspath(Path(__file__).resolve().parents[1])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from scrapers.clubelo.trino_auth import connect

    return connect()


@contextlib.contextmanager
def _cursor():
    conn = _connect()
    clean_exit = False
    try:
        yield conn.cursor()
        clean_exit = True
    finally:
        closer = getattr(conn, "close", None)
        if callable(closer):
            if clean_exit:
                closer()
            else:
                try:
                    closer()
                except Exception:
                    pass


def _q(cur: Any, sql: str) -> list[Any]:
    cur.execute(sql)
    return list(cur.fetchall() or [])


def _coerce_date(value: Any) -> dt.date:
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if isinstance(value, str):
        return dt.date.fromisoformat(value.strip()[:10])
    raise ValueError(f"Unsupported date value: {value!r}")


def verify_view(cur: Any) -> list[str]:
    """Run read-only verification against Trino and return a list of problems."""
    problems: list[str] = []
    all_names = (VIEW_NAME, *CORE_SILVER_TABLES)
    names_sql = ", ".join(f"'{name}'" for name in all_names)

    table_rows = _q(
        cur,
        f"""
        SELECT table_name, table_type
        FROM {CATALOG}.information_schema.tables
        WHERE table_schema = '{SCHEMA}'
          AND table_name IN ({names_sql})
        """,
    )
    table_types = {str(name): str(ttype) for name, ttype in table_rows}

    view_type = table_types.get(VIEW_NAME)
    if view_type != "VIEW":
        problems.append(
            f"{FULL_VIEW}: table_type={view_type!r}, expected 'VIEW' (no physical table)"
        )

    for core_name in CORE_SILVER_TABLES:
        core_type = table_types.get(core_name)
        if core_type != "BASE TABLE":
            problems.append(
                f"{CATALOG}.{SCHEMA}.{core_name}: table_type={core_type!r}, expected 'BASE TABLE'"
            )

    core_mv_sql = "\nUNION ALL\n".join(
        f"SELECT '{name}' AS table_name, array_agg(DISTINCT model_version) AS mvs "
        f"FROM {CATALOG}.{SCHEMA}.{name}"
        for name in CORE_SILVER_TABLES
    )
    for table_name, mvs in _q(cur, core_mv_sql):
        mv_list = sorted(str(v) for v in (mvs or []))
        if mv_list != ["web-2026"]:
            problems.append(
                f"{CATALOG}.{SCHEMA}.{table_name}: model_version={mv_list!r}, expected ['web-2026']"
            )

    if view_type != "VIEW":
        return problems

    summary_rows = _q(
        cur,
        f"""
        SELECT
            count(*) AS total_rows,
            count(DISTINCT club_key) AS distinct_clubs,
            min(rating_date) AS min_date,
            max(rating_date) AS max_date,
            array_agg(DISTINCT model_version) AS model_versions,
            count_if(
                club_key IS NULL OR club_key = ''
                OR rating_date IS NULL
                OR model_version IS NULL OR model_version = ''
                OR club_name IS NULL OR club_name = ''
                OR elo IS NULL
            ) AS null_rows,
            (SELECT max(rating_date) FROM {CATALOG}.{SCHEMA}.clubelo_club_rating_daily) AS daily_max_date
        FROM {FULL_VIEW}
        """,
    )
    if not summary_rows:
        problems.append(f"{FULL_VIEW}: summary query returned 0 rows")
        return problems

    (
        total_rows,
        distinct_clubs,
        raw_min_date,
        raw_max_date,
        raw_mvs,
        null_rows,
        raw_daily_max,
    ) = summary_rows[0]

    if int(total_rows or 0) <= 0:
        problems.append(f"{FULL_VIEW}: row count is {total_rows}, expected > 0")
    if raw_min_date is None or _coerce_date(raw_min_date) != EXPECTED_FIRST_DATE:
        problems.append(
            f"{FULL_VIEW}: min(rating_date)={raw_min_date!r}, expected {EXPECTED_FIRST_DATE}"
        )
    if raw_max_date is None:
        problems.append(f"{FULL_VIEW}: max(rating_date) is NULL")
    else:
        max_date = _coerce_date(raw_max_date)
        if max_date < EXPECTED_MIN_LATEST_DATE:
            problems.append(
                f"{FULL_VIEW}: max(rating_date)={max_date}, expected >= {EXPECTED_MIN_LATEST_DATE}"
            )
        if raw_daily_max is not None and max_date < _coerce_date(raw_daily_max):
            problems.append(
                f"{FULL_VIEW}: max(rating_date)={max_date} < daily max {_coerce_date(raw_daily_max)}"
            )

    actual_mvs = sorted(str(v) for v in (raw_mvs or []))
    if actual_mvs != sorted(EXPECTED_MODEL_VERSIONS):
        problems.append(
            f"{FULL_VIEW}: model_version={actual_mvs!r}, expected {sorted(EXPECTED_MODEL_VERSIONS)!r}"
        )
    if int(null_rows or 0) != 0:
        problems.append(f"{FULL_VIEW}: null_rows={null_rows}, expected 0")

    dup_rows = _q(
        cur,
        f"""
        SELECT count(*)
        FROM (
            SELECT club_key, rating_date, model_version
            FROM {FULL_VIEW}
            GROUP BY club_key, rating_date, model_version
            HAVING count(*) > 1
        ) t
        """,
    )
    dup_count = int(dup_rows[0][0]) if dup_rows else 0
    if dup_count != 0:
        problems.append(
            f"{FULL_VIEW}: {dup_count} duplicate (club_key, rating_date, model_version) key(s)"
        )

    bayern_rows = _q(
        cur,
        f"""
        SELECT
            count_if(model_version = 'api-legacy') AS legacy_rows,
            count_if(model_version = 'web-2026') AS web_rows,
            min(CASE WHEN model_version = 'api-legacy' THEN rating_date END) AS legacy_min_date,
            count_if(model_version = 'api-legacy' AND club_name_raw = 'Bayern Munich') AS bayern_munich_rows,
            count_if(model_version = 'api-legacy' AND calibration_offset IS NOT NULL) AS calibrated_legacy_rows,
            coalesce(max(calibration_overlap_points), 0) AS max_overlap_points
        FROM {FULL_VIEW}
        WHERE club_key = 'Bayern'
        """,
    )
    if not bayern_rows:
        problems.append(f"{FULL_VIEW}: missing spot-check club 'Bayern'")
    else:
        leg_n, web_n, leg_min, bm_n, cal_n, max_ov = bayern_rows[0]
        if int(leg_n or 0) == 0 or int(web_n or 0) == 0:
            problems.append(
                f"{FULL_VIEW}: Bayern expected both api-legacy ({leg_n}) and web-2026 ({web_n}) rows"
            )
        if leg_min is None or _coerce_date(leg_min) != EXPECTED_FIRST_DATE:
            problems.append(
                f"{FULL_VIEW}: Bayern api-legacy min_date={leg_min!r}, expected {EXPECTED_FIRST_DATE}"
            )
        if int(bm_n or 0) == 0:
            problems.append(
                f"{FULL_VIEW}: Bayern missing mapped 'Bayern Munich' archive rows"
            )
        if int(max_ov or 0) < 3 or int(cal_n or 0) != int(leg_n or 0):
            problems.append(
                f"{FULL_VIEW}: Bayern calibration incomplete (overlap={max_ov}, calibrated={cal_n}/{leg_n})"
            )

    spot_sql = ", ".join(f"'{k}'" for k in SPOT_CHECK_CLUBS)
    spot_rows = _q(
        cur,
        f"""
        SELECT
            club_key,
            count_if(model_version = 'api-legacy') AS legacy_rows,
            count_if(model_version = 'web-2026') AS web_rows
        FROM {FULL_VIEW}
        WHERE club_key IN ({spot_sql})
        GROUP BY club_key
        """,
    )
    spot_map = {str(k): (int(l or 0), int(w or 0)) for k, l, w in spot_rows}
    for key in SPOT_CHECK_CLUBS:
        leg_c, web_c = spot_map.get(key, (0, 0))
        if leg_c == 0 or web_c == 0:
            problems.append(
                f"{FULL_VIEW}: spot-check club {key!r} incomplete (api-legacy={leg_c}, web-2026={web_c})"
            )

    print(
        f"{FULL_VIEW}: type={view_type} rows={total_rows} clubs={distinct_clubs} "
        f"dates={raw_min_date}..{raw_max_date} model_versions={actual_mvs} "
        f"null_rows={null_rows} dup_keys={dup_count}"
    )
    return problems


def cmd_render(_args: argparse.Namespace) -> int:
    print(build_create_view_ddl())
    return 0


def cmd_apply(args: argparse.Namespace) -> int:
    ddl = build_create_view_ddl()
    if args.dry_run:
        print(ddl + ";")
        return 0
    with _cursor() as cur:
        _q(cur, ddl)
    print(f"applied: {FULL_VIEW}")
    return 0


def cmd_verify(_args: argparse.Namespace) -> int:
    with _cursor() as cur:
        problems = verify_view(cur)
    for problem in problems:
        print(f"ERROR: {problem}", file=sys.stderr)
    return 1 if problems else 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_render = sub.add_parser("render", help="Print CREATE OR REPLACE VIEW DDL offline")
    p_render.set_defaults(func=cmd_render)

    p_apply = sub.add_parser("apply", help="Create or replace the Trino virtual VIEW")
    p_apply.add_argument(
        "--dry-run",
        action="store_true",
        help="Print CREATE OR REPLACE VIEW DDL without connecting to Trino",
    )
    p_apply.set_defaults(func=cmd_apply)

    p_verify = sub.add_parser("verify", help="Verify VIEW metadata, boundaries, keys, and mapping")
    p_verify.set_defaults(func=cmd_verify)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
