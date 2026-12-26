"""Offline SQL tests for ``dags/sql/views/clubelo_elo_history_long.sql`` (#2875).

Transpiles the Trino view SQL via sqlglot to DuckDB and executes it over typed
in-memory Bronze archive and Silver ClubElo tables built from the repository's
canonical schemas (``scripts.clubelo_load_github_archive.SCHEMA``,
``tests/fixtures/bronze_schemas.json``, and
``configs/medallion/clubelo_silver/core_schema.yaml``).
"""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pytest
import yaml

pytestmark = pytest.mark.unit

sqlglot = pytest.importorskip("sqlglot")
duckdb = pytest.importorskip("duckdb")

ROOT = Path(__file__).resolve().parents[3]
SQL_PATH = ROOT / "dags" / "sql" / "views" / "clubelo_elo_history_long.sql"
SILVER_SCHEMA_PATH = ROOT / "configs" / "medallion" / "clubelo_silver" / "core_schema.yaml"
BRONZE_FIXTURE_PATH = ROOT / "tests" / "fixtures" / "bronze_schemas.json"
GH_LOADER_PATH = ROOT / "scripts" / "clubelo_load_github_archive.py"

SILVER_SCHEMA = yaml.safe_load(SILVER_SCHEMA_PATH.read_text(encoding="utf-8"))
_FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding="utf-8"))["tables"]


def _load_gh_loader_schema() -> dict[str, str]:
    spec = importlib.util.spec_from_file_location("clubelo_load_github_archive_2875", GH_LOADER_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["clubelo_load_github_archive_2875"] = mod
    spec.loader.exec_module(mod)
    out: dict[str, str] = {}
    for field in mod.SCHEMA:
        t = field.type
        if pa.types.is_date32(t):
            out[field.name] = "date"
        elif pa.types.is_timestamp(t):
            out[field.name] = "timestamp(6)"
        elif pa.types.is_string(t):
            out[field.name] = "varchar"
        elif pa.types.is_float64(t):
            out[field.name] = "double"
        else:
            raise AssertionError(f"Unexpected Arrow type in github archive schema: {t}")
    return out


def _silver_table_columns(table_name: str) -> dict[str, str]:
    spec = SILVER_SCHEMA["tables"][table_name]
    cols = {c["name"]: c["type"].lower() for c in spec["columns"]}
    for c in SILVER_SCHEMA["lineage_columns"]:
        cols[c["name"]] = c["type"].lower()
    cols["_silver_created_at"] = "timestamp(6)"
    return cols


GH_ARCHIVE_COLUMNS = _load_gh_loader_schema()
API_ARCHIVE_COLUMNS = _FIXTURE_TABLES["bronze.clubelo_api_snapshot_archive"]["columns"]
SILVER_CLUB_COLUMNS = _silver_table_columns("clubelo_club")
SILVER_HISTORY_COLUMNS = _silver_table_columns("clubelo_club_elo_history")
SILVER_DAILY_COLUMNS = _silver_table_columns("clubelo_club_rating_daily")

TRINO_TO_DUCKDB_DDL = {
    "varchar": "VARCHAR",
    "integer": "INTEGER",
    "bigint": "BIGINT",
    "double": "DOUBLE",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp(6)": "TIMESTAMP",
}

DUCKDB_TO_TRINO = {
    "VARCHAR": "varchar",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "DOUBLE": "double",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "TIMESTAMP": "timestamp(6)",
}

EXPECTED_OUTPUT_SCHEMA = [
    ("club_key", "varchar"),
    ("rating_date", "date"),
    ("model_version", "varchar"),
    ("club_slug", "varchar"),
    ("club_name", "varchar"),
    ("club_name_raw", "varchar"),
    ("country", "varchar"),
    ("country_raw", "varchar"),
    ("elo", "double"),
    ("elo_web2026_calibrated", "double"),
    ("calibration_offset", "double"),
    ("calibration_overlap_points", "bigint"),
    ("golo", "double"),
    ("rank", "integer"),
    ("level", "integer"),
    ("is_provisional", "boolean"),
    ("is_club_mapped", "boolean"),
    ("club_match_method", "varchar"),
    ("source_table", "varchar"),
    ("source_model_version", "varchar"),
    ("_bronze_batch_id", "varchar"),
    ("_bronze_ingested_at", "timestamp(6)"),
]


def _gh_row(**overrides):
    row = {
        "rating_date": date(2000, 7, 1),
        "club": "Bayern Munich",
        "country": "GER",
        "elo": 1950.5,
        "source_repo": "xgabora/Club-Football-Match-Data",
        "source_commit": "25882a58a736daf7ece3781940eac17ae1117a66",
        "source_file_sha256": "deadbeef",
        "model_version": "api-legacy-mirror",
        "_source": "clubelo_github_xgabora",
        "_ingested_at": datetime(2026, 12, 7, 12, 0, 0),
        "_batch_id": "clubelo-xgabora-archive-20261207",
    }
    row.update(overrides)
    return row


def _api_row(**overrides):
    row = {
        "rank": 5,
        "club": "Bayern",
        "country": "GER",
        "level": 1,
        "elo": 1980.25,
        "valid_from": date(2025, 8, 1),
        "valid_to": date(2025, 8, 10),
        "rating_date": "2025-08-01",
        "source_file": "2025-08-01.csv",
        "model_version": "api-legacy",
        "_source": "clubelo_api_cache",
        "_ingested_at": datetime(2026, 9, 24, 19, 0, 0),
        "_batch_id": "clubelo-archive-20260924",
    }
    row.update(overrides)
    return row


def _club_row(**overrides):
    row = {
        "club_key": "Bayern",
        "slug": "Bayern",
        "name": "Bayern München",
        "manifest_club_name": "Bayern München",
        "country": "GER",
        "level": 1,
        "level_group": "Top",
        "level_section": "Germany",
        "is_provisional": False,
        "has_history": True,
        "first_rating_date": date(2026, 10, 8),
        "last_rating_date": date(2026, 12, 25),
        "rating_days_count": 60,
        "model_version": "web-2026",
        "_bronze_batch_id": "daily-001",
        "_bronze_ingested_at": datetime(2026, 12, 25, 6, 0, 0),
        "_bronze_source": "clubelo_html",
        "_silver_created_at": datetime(2026, 12, 25, 6, 15, 0),
    }
    row.update(overrides)
    return row


def _history_row(**overrides):
    row = {
        "slug": "Bayern",
        "point_date": date(2024, 5, 1),
        "point_seq": 1,
        "elo": 1954.7,
        "golo": 0.04,
        "segment_id": 1,
        "captured_rating_date": date(2026, 12, 20),
        "fetched_at": datetime(2026, 12, 20, 8, 0, 0),
        "model_version": "web-2026",
        "_bronze_batch_id": "hist-001",
        "_bronze_ingested_at": datetime(2026, 12, 20, 9, 0, 0),
        "_bronze_source": "clubelo_html",
        "_silver_created_at": datetime(2026, 12, 25, 6, 15, 0),
    }
    row.update(overrides)
    return row


def _daily_row(**overrides):
    row = {
        "rating_date": date(2026, 12, 25),
        "club_key": "Bayern",
        "slug": "Bayern",
        "name": "Bayern München",
        "country": "GER",
        "level": 1,
        "level_group": "Top",
        "level_section": "Germany",
        "rank": 2,
        "elo": 2010,
        "elo_precise": 2010.42,
        "golo": 0.05,
        "elo_delta_1d": 1.5,
        "elo_delta_1d_raw": "+1.50",
        "is_provisional": False,
        "page_created_at": datetime(2026, 12, 25, 5, 0, 0),
        "fetched_at": datetime(2026, 12, 25, 5, 30, 0),
        "model_version": "web-2026",
        "_bronze_batch_id": "daily-002",
        "_bronze_ingested_at": datetime(2026, 12, 25, 6, 0, 0),
        "_bronze_source": "clubelo_html",
        "_silver_created_at": datetime(2026, 12, 25, 6, 15, 0),
    }
    row.update(overrides)
    return row


def _run_sql(
    *,
    gh_rows: list[dict] = (),
    api_rows: list[dict] = (),
    club_rows: list[dict] = (),
    history_rows: list[dict] = (),
    daily_rows: list[dict] = (),
) -> tuple[list[dict], list[tuple[str, str]]]:
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute("CREATE SCHEMA bronze")
        con.execute("CREATE SCHEMA silver")
        table_specs = (
            ("bronze.clubelo_github_elo_archive", GH_ARCHIVE_COLUMNS, gh_rows),
            ("bronze.clubelo_api_snapshot_archive", API_ARCHIVE_COLUMNS, api_rows),
            ("silver.clubelo_club", SILVER_CLUB_COLUMNS, club_rows),
            ("silver.clubelo_club_elo_history", SILVER_HISTORY_COLUMNS, history_rows),
            ("silver.clubelo_club_rating_daily", SILVER_DAILY_COLUMNS, daily_rows),
        )
        for full_name, cols, rows in table_specs:
            ddl = ", ".join(f'"{c}" {TRINO_TO_DUCKDB_DDL[t]}' for c, t in cols.items())
            con.execute(f"CREATE TABLE {full_name} ({ddl})")
            if rows:
                col_list = ", ".join(f'"{c}"' for c in cols)
                marks = ", ".join("?" for _ in cols)
                con.executemany(
                    f"INSERT INTO {full_name} ({col_list}) VALUES ({marks})",
                    [[r.get(c) for c in cols] for r in rows],
                )

        sql = sqlglot.transpile(
            SQL_PATH.read_text(encoding="utf-8"),
            read="trino",
            write="duckdb",
        )[0]
        sql = sql.replace("iceberg.bronze.", "bronze.").replace("iceberg.silver.", "silver.")
        described = con.execute(f"DESCRIBE SELECT * FROM ({sql}) AS v").fetchall()
        trino_cols = [(r[0], DUCKDB_TO_TRINO[r[1]]) for r in described]
        cur = con.execute(sql)
        names = [d[0] for d in cur.description]
        out = [dict(zip(names, vals)) for vals in cur.fetchall()]
    finally:
        con.close()
    return out, trino_cols


def test_output_schema_exact_columns_and_types():
    rows, trino_cols = _run_sql()
    assert rows == []
    assert trino_cols == EXPECTED_OUTPUT_SCHEMA


def test_alias_table_has_no_duplicate_keys():
    raw_sql = SQL_PATH.read_text(encoding="utf-8")
    # Extract the club_alias_map CTE up to the next CTE so DuckDB executes the exact VALUES.
    start = raw_sql.index("club_alias_map AS (")
    end = raw_sql.index("),\nsilver_clubs AS (")
    cte_sql = "WITH " + raw_sql[start : end + 1] + " SELECT legacy_country, legacy_club, canonical_club_key FROM club_alias_map"
    transpiled = sqlglot.transpile(cte_sql, read="trino", write="duckdb")[0]
    con = duckdb.connect(":memory:")
    try:
        entries = con.execute(transpiled).fetchall()
    finally:
        con.close()
    assert len(entries) >= 120
    pairs = [(c, club) for c, club, _ in entries]
    assert len(pairs) == len(set(pairs)), "Duplicate (legacy_country, legacy_club) in club_alias_map"
    assert all(c and club and target for c, club, target in entries)


def test_long_timeline_2000_to_2026_and_model_version_separation():
    rows, _ = _run_sql(
        club_rows=[_club_row()],
        gh_rows=[
            _gh_row(rating_date=date(2000, 7, 1), elo=1940.0),
            _gh_row(rating_date=date(2024, 5, 1), elo=1937.8),
        ],
        api_rows=[
            _api_row(rating_date="2025-08-01", elo=1980.25, rank=3, level=1),
        ],
        history_rows=[
            _history_row(point_date=date(2024, 5, 1), elo=1954.7),
            _history_row(point_date=date(2025, 8, 1), elo=1999.1),
        ],
        daily_rows=[
            _daily_row(rating_date=date(2026, 12, 25), elo=2010, elo_precise=2010.42),
        ],
    )
    assert len(rows) == 6
    by_key = {(r["club_key"], r["rating_date"], r["model_version"]): r for r in rows}
    assert len(by_key) == 6

    # 2000-07-01 GH archive
    r_2000 = by_key[("Bayern", date(2000, 7, 1), "api-legacy")]
    assert r_2000["source_model_version"] == "api-legacy-mirror"
    assert r_2000["source_table"] == "bronze.clubelo_github_elo_archive"
    assert r_2000["club_name"] == "Bayern München"
    assert r_2000["club_name_raw"] == "Bayern Munich"
    assert r_2000["elo"] == 1940.0

    # Overlap dates 2024-05-01 and 2025-08-01 keep BOTH api-legacy and web-2026 rows separately.
    assert by_key[("Bayern", date(2024, 5, 1), "api-legacy")]["elo"] == 1937.8
    assert by_key[("Bayern", date(2024, 5, 1), "web-2026")]["elo"] == 1954.7
    assert by_key[("Bayern", date(2025, 8, 1), "api-legacy")]["elo"] == 1980.25
    assert by_key[("Bayern", date(2025, 8, 1), "api-legacy")]["source_model_version"] == "api-legacy"
    assert by_key[("Bayern", date(2025, 8, 1), "api-legacy")]["rank"] == 3
    assert by_key[("Bayern", date(2025, 8, 1), "web-2026")]["elo"] == 1999.1

    # Latest daily
    r_2026 = by_key[("Bayern", date(2026, 12, 25), "web-2026")]
    assert r_2026["source_table"] == "silver.clubelo_club_rating_daily"
    assert r_2026["elo"] == 2010.42


def test_web_2026_dedup_daily_wins_over_history_with_elo_precise():
    rows, _ = _run_sql(
        club_rows=[_club_row()],
        history_rows=[
            _history_row(point_date=date(2026, 10, 10), elo=2001.11, golo=0.01),
            _history_row(point_date=date(2026, 10, 11), elo=2002.22, golo=0.02),
        ],
        daily_rows=[
            # Same date as history -> daily wins and prefers elo_precise
            _daily_row(
                rating_date=date(2026, 10, 10),
                elo=2001,
                elo_precise=2001.99,
                golo=0.09,
                rank=1,
                level=1,
                is_provisional=False,
            ),
            # Daily without elo_precise falls back to CAST(elo AS DOUBLE)
            _daily_row(
                rating_date=date(2026, 10, 12),
                elo=2005,
                elo_precise=None,
                rank=None,
                level=1,
                is_provisional=True,
            ),
        ],
    )
    assert len(rows) == 3
    by_dt = {r["rating_date"]: r for r in rows}
    assert by_dt[date(2026, 10, 10)]["source_table"] == "silver.clubelo_club_rating_daily"
    assert by_dt[date(2026, 10, 10)]["elo"] == 2001.99
    assert by_dt[date(2026, 10, 10)]["rank"] == 1
    assert by_dt[date(2026, 10, 11)]["source_table"] == "silver.clubelo_club_elo_history"
    assert by_dt[date(2026, 10, 11)]["elo"] == 2002.22
    assert by_dt[date(2026, 10, 12)]["elo"] == 2005.0
    assert by_dt[date(2026, 10, 12)]["is_provisional"] is True


def test_api_legacy_dedup_api_snapshot_wins_over_github_and_alias_collision():
    rows, _ = _run_sql(
        club_rows=[
            _club_row(club_key="Bayern", slug="Bayern", name="Bayern München", manifest_club_name="Bayern München"),
            _club_row(club_key="Gladbach", slug="Gladbach", name="Gladbach", manifest_club_name="Gladbach"),
        ],
        gh_rows=[
            # Same date as API archive -> API snapshot must win
            _gh_row(rating_date=date(2025, 8, 1), club="Bayern Munich", elo=1910.0),
            # Two different legacy spellings resolving to Gladbach on the same date -> 1 deduped row
            _gh_row(rating_date=date(2025, 1, 15), club="MGladbach", elo=1670.0),
            _gh_row(rating_date=date(2025, 1, 15), club="M'gladbach", elo=1678.0),
        ],
        api_rows=[
            _api_row(rating_date="2025-08-01", club="Bayern", elo=1915.5, rank=4, level=1),
        ],
    )
    by_key = {(r["club_key"], r["rating_date"]): r for r in rows}
    assert len(rows) == 2
    assert by_key[("Bayern", date(2025, 8, 1))]["source_table"] == "bronze.clubelo_api_snapshot_archive"
    assert by_key[("Bayern", date(2025, 8, 1))]["elo"] == 1915.5
    assert by_key[("Gladbach", date(2025, 1, 15))]["club_key"] == "Gladbach"


def test_club_name_mapping_aliases_country_norm_and_exact_norm():
    rows, _ = _run_sql(
        club_rows=[
            _club_row(club_key="Bayern", slug="Bayern", name="Bayern München", country="GER"),
            _club_row(club_key="atletico", slug="atletico", name="Atlético", manifest_club_name="Atlético", country="ESP"),
            _club_row(club_key="Forest", slug="Forest", name="Forest", country="ENG"),
            _club_row(club_key="Swansea", slug="Swansea", name="Swansea", country="WAL"),
            _club_row(club_key="Farul", slug="Farul", name="Farul", country="ROU"),
            _club_row(club_key="istanbul-basaksehir", slug="istanbul-basaksehir", name="Başakşehir", country="TUR"),
            _club_row(club_key="SpartaRotterdam", slug="SpartaRotterdam", name="Sparta", manifest_club_name="Sparta", country="NED"),
            _club_row(club_key="una-strassen", slug="una-strassen", name="UNA Strassen", manifest_club_name="UNA Strassen", country="LUX"),
            # Duplicate name in Silver: has_history=True must win deterministically with 0 fan-out
            _club_row(club_key="DupGood", slug="DupGood", name="Dup Club", manifest_club_name="Dup Club", country="FRA", has_history=True, rating_days_count=60),
            _club_row(club_key="~FRA:Dup Club", slug=None, name="Dup Club", manifest_club_name=None, country="FRA", has_history=False, rating_days_count=10),
        ],
        gh_rows=[
            _gh_row(rating_date=date(2020, 1, 1), club="Bayern Munich", country="GER", elo=1900.0),
            _gh_row(rating_date=date(2020, 1, 1), club="Ath Madrid", country="ESP", elo=1850.0),
            _gh_row(rating_date=date(2020, 1, 1), club="Nottm Forest", country="ENG", elo=1600.0),
            _gh_row(rating_date=date(2025, 1, 1), club="Nott'm Forest", country="ENG", elo=1750.0),
            _gh_row(rating_date=date(2020, 1, 1), club="Swansea", country="ENG", elo=1610.0),
            _gh_row(rating_date=date(2020, 1, 1), club="Viitorul", country="ROM", elo=1450.0),
            _gh_row(rating_date=date(2020, 1, 1), club="Buyuksehyr", country="TUR", elo=1580.0),
            _gh_row(rating_date=date(2020, 1, 1), club="Sparta Rotterdam", country="NED", elo=1480.0),
            _gh_row(rating_date=date(2020, 1, 1), club="Dup Club", country="FRA", elo=1400.0),
        ],
        api_rows=[
            _api_row(rating_date="2025-08-01", club="Bueyueksehir", country="TUR", elo=1510.0),
            _api_row(rating_date="2025-08-01", club="Una Strassen", country="LUX", elo=1050.0),
        ],
    )
    assert len(rows) == 11
    by_raw = {(r["club_name_raw"], r["rating_date"]): r for r in rows}

    assert by_raw[("Bayern Munich", date(2020, 1, 1))]["club_key"] == "Bayern"
    assert by_raw[("Bayern Munich", date(2020, 1, 1))]["club_match_method"] == "alias_table"
    assert by_raw[("Ath Madrid", date(2020, 1, 1))]["club_key"] == "atletico"
    assert by_raw[("Nottm Forest", date(2020, 1, 1))]["club_key"] == "Forest"
    assert by_raw[("Nott'm Forest", date(2025, 1, 1))]["club_key"] == "Forest"
    # Welsh club mapped across ENG -> WAL
    assert by_raw[("Swansea", date(2020, 1, 1))]["club_key"] == "Swansea"
    assert by_raw[("Swansea", date(2020, 1, 1))]["country"] == "WAL"
    assert by_raw[("Swansea", date(2020, 1, 1))]["country_raw"] == "ENG"
    # ROM -> ROU + alias Viitorul -> Farul
    assert by_raw[("Viitorul", date(2020, 1, 1))]["club_key"] == "Farul"
    assert by_raw[("Viitorul", date(2020, 1, 1))]["country"] == "ROU"
    assert by_raw[("Buyuksehyr", date(2020, 1, 1))]["club_key"] == "istanbul-basaksehir"
    assert by_raw[("Bueyueksehir", date(2025, 8, 1))]["club_key"] == "istanbul-basaksehir"
    # Multi-punctuation ASCII normalization
    assert by_raw[("Sparta Rotterdam", date(2020, 1, 1))]["club_key"] == "SpartaRotterdam"
    assert by_raw[("Sparta Rotterdam", date(2020, 1, 1))]["club_match_method"] == "normalized_country"
    assert by_raw[("Una Strassen", date(2025, 8, 1))]["club_key"] == "una-strassen"
    assert by_raw[("Una Strassen", date(2025, 8, 1))]["club_match_method"] == "normalized_country"
    # Exact match prefers has_history=True with zero fan-out
    assert by_raw[("Dup Club", date(2020, 1, 1))]["club_key"] == "DupGood"
    assert by_raw[("Dup Club", date(2020, 1, 1))]["club_match_method"] == "exact_country"


def test_unmapped_legacy_clubs_preserved_without_collision():
    rows, _ = _run_sql(
        gh_rows=[
            _gh_row(rating_date=date(2015, 7, 1), club="Bordeaux", country="FRA", elo=1690.0),
            _gh_row(rating_date=date(2015, 7, 1), club="Reggina", country="ITA", elo=1450.0),
        ],
        api_rows=[
            _api_row(rating_date="2026-07-13", club="College Europa", country="GIB", elo=956.0),
        ],
    )
    assert len(rows) == 3
    by_raw = {r["club_name_raw"]: r for r in rows}
    assert by_raw["Bordeaux"]["club_key"] == "legacy:FRA:Bordeaux"
    assert by_raw["Bordeaux"]["is_club_mapped"] is False
    assert by_raw["Bordeaux"]["club_match_method"] == "unmapped_legacy"
    assert by_raw["Bordeaux"]["club_slug"] is None
    assert by_raw["Bordeaux"]["elo_web2026_calibrated"] is None
    assert by_raw["Bordeaux"]["calibration_overlap_points"] == 0
    assert by_raw["Reggina"]["club_key"] == "legacy:ITA:Reggina"
    assert by_raw["College Europa"]["club_key"] == "legacy:GIB:College Europa"


def test_per_club_overlap_calibration_threshold_and_math():
    rows, _ = _run_sql(
        club_rows=[
            _club_row(club_key="Bayern", slug="Bayern", name="Bayern München", country="GER"),
            _club_row(club_key="FewOverlap", slug="FewOverlap", name="Few Overlap", country="GER"),
        ],
        gh_rows=[
            # 3 overlap dates for Bayern: diffs +10, +20, +30 -> avg offset = +20.0
            _gh_row(rating_date=date(2024, 1, 1), club="Bayern Munich", elo=1900.0),
            _gh_row(rating_date=date(2024, 2, 1), club="Bayern Munich", elo=1910.0),
            _gh_row(rating_date=date(2024, 3, 1), club="Bayern Munich", elo=1920.0),
            # Historical date without overlap also gets +20.0
            _gh_row(rating_date=date(2000, 7, 1), club="Bayern Munich", elo=1800.0),
            # Only 2 overlap dates for FewOverlap -> calibration_offset stays NULL
            _gh_row(rating_date=date(2024, 1, 1), club="Few Overlap", elo=1500.0),
            _gh_row(rating_date=date(2024, 2, 1), club="Few Overlap", elo=1505.0),
        ],
        history_rows=[
            _history_row(slug="Bayern", point_date=date(2024, 1, 1), elo=1910.0),
            _history_row(slug="Bayern", point_date=date(2024, 2, 1), elo=1930.0),
            _history_row(slug="Bayern", point_date=date(2024, 3, 1), elo=1950.0),
            _history_row(slug="FewOverlap", point_date=date(2024, 1, 1), elo=1550.0),
            _history_row(slug="FewOverlap", point_date=date(2024, 2, 1), elo=1555.0),
        ],
    )
    by_key = {(r["club_key"], r["rating_date"], r["model_version"]): r for r in rows}

    r_leg_2000 = by_key[("Bayern", date(2000, 7, 1), "api-legacy")]
    assert r_leg_2000["calibration_overlap_points"] == 3
    assert r_leg_2000["calibration_offset"] == pytest.approx(20.0)
    assert r_leg_2000["elo_web2026_calibrated"] == pytest.approx(1820.0)

    r_web_2024 = by_key[("Bayern", date(2024, 1, 1), "web-2026")]
    assert r_web_2024["calibration_offset"] == pytest.approx(0.0)
    assert r_web_2024["elo_web2026_calibrated"] == pytest.approx(1910.0)
    assert r_web_2024["calibration_overlap_points"] is None

    r_few = by_key[("FewOverlap", date(2024, 1, 1), "api-legacy")]
    assert r_few["calibration_overlap_points"] == 2
    assert r_few["calibration_offset"] is None
    assert r_few["elo_web2026_calibrated"] is None


def test_null_keys_and_invalid_dates_filtered():
    rows, _ = _run_sql(
        club_rows=[_club_row()],
        gh_rows=[
            _gh_row(rating_date=None, club="Bayern Munich", elo=1900.0),
            _gh_row(rating_date=date(2020, 1, 1), club="", elo=1900.0),
            _gh_row(rating_date=date(2020, 1, 1), club="Bayern Munich", elo=None),
        ],
        api_rows=[
            _api_row(rating_date="not-a-date", club="Bayern", elo=1900.0),
            _api_row(rating_date="2025-08-01", club=None, elo=1900.0),
            _api_row(rating_date="2025-08-01", club="Bayern", elo=None),
        ],
        history_rows=[
            _history_row(slug=None, point_date=date(2024, 5, 1), elo=1900.0),
            _history_row(slug="Bayern", point_date=None, elo=1900.0),
            _history_row(slug="Bayern", point_date=date(2024, 5, 1), elo=None),
        ],
        daily_rows=[
            _daily_row(club_key=None, rating_date=date(2026, 12, 25), elo=2000),
            _daily_row(club_key="Bayern", rating_date=None, elo=2000),
            _daily_row(club_key="Bayern", rating_date=date(2026, 12, 25), elo=None),
        ],
    )
    assert rows == []
