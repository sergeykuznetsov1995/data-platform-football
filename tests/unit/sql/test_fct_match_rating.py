"""
Unit tests for the frozen Gold ``fct_match_rating`` SQL logic (E4.5 / #2827).

Legacy ``dags/sql/silver/sofascore_player_ratings.sql`` was retired in #2827;
this test seeds the ``silver_sofascore_player_ratings`` input table directly in
DuckDB to keep verifying the frozen Gold ``fct_match_rating.sql`` contract.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Any, Dict, List

import pytest


PROJECT_ROOT = Path(__file__).resolve().parents[3]
GOLD_PATH = PROJECT_ROOT / "dags" / "sql" / "gold" / "fct_match_rating.sql"

_DAGS_DIR = PROJECT_ROOT / "dags"
if str(_DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(_DAGS_DIR))


pytestmark = pytest.mark.unit


# ---------------------------------------------------------------------------
# Translation
# ---------------------------------------------------------------------------


def _collapse_call(sql: str, fn_name: str) -> str:
    out = []
    i = 0
    n = len(sql)
    while i < n:
        if sql[i:i + len(fn_name)].lower() == fn_name.lower():
            j = i + len(fn_name)
            while j < n and sql[j] in " \t\n\r":
                j += 1
            if j < n and sql[j] == "(":
                depth = 1
                j += 1
                inner_start = j
                while j < n and depth > 0:
                    if sql[j] == "(":
                        depth += 1
                    elif sql[j] == ")":
                        depth -= 1
                    if depth == 0:
                        break
                    j += 1
                out.append(sql[inner_start:j])
                i = j + 1
                continue
        out.append(sql[i])
        i += 1
    return "".join(out)


_ICEBERG_TO_LOCAL = {
    "iceberg.silver.sofascore_player_ratings": "silver_sofascore_player_ratings",
}


def _translate(sql: str) -> str:
    for k, v in _ICEBERG_TO_LOCAL.items():
        sql = sql.replace(k, v)
    sql = _collapse_call(sql, "to_utf8")
    sql = _collapse_call(sql, "to_hex")
    sql = re.sub(r"\bxxhash64\b", "md5", sql, flags=re.IGNORECASE)
    sql = sql.replace("timestamp(6)", "timestamp")
    return sql


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def duck_conn():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    yield con
    con.close()


@pytest.fixture(autouse=True)
def _reset_schemas(duck_conn):
    duck_conn.execute("DROP TABLE IF EXISTS silver_sofascore_player_ratings")
    duck_conn.execute(
        """
        CREATE TABLE silver_sofascore_player_ratings (
            match_id_canonical  VARCHAR,
            player_id_canonical VARCHAR,
            team_side           VARCHAR,
            rating              DOUBLE,
            position            VARCHAR,
            league              VARCHAR,
            season              VARCHAR,
            _ingested_at        TIMESTAMP
        )
        """
    )
    yield


def _seed(duck_conn) -> None:
    """Synthetic Silver fixture for frozen Gold fct_match_rating."""
    duck_conn.execute(
        """
        INSERT INTO silver_sofascore_player_ratings VALUES
          ('M_FBREF_HEX', 'fb_p1', 'home', 6.5, 'GK', 'ENG-Premier League', '2425',
           TIMESTAMP '2026-05-08 12:00:00'),
          ('M_FBREF_HEX', 'fb_p2', 'away', 7.4, 'DF', 'ENG-Premier League', '2425',
           TIMESTAMP '2026-05-08 12:00:00'),
          ('M_FBREF_HEX', 'fb_p3', 'home', 8.3, 'MF', 'ENG-Premier League', '2425',
           TIMESTAMP '2026-05-08 12:00:00'),
          ('M_FBREF_HEX', 'ss_P4', 'away', 9.1, 'FW', 'ENG-Premier League', '2425',
           TIMESTAMP '2026-05-08 12:00:00'),
          ('M_FBREF_HEX', 'ss_P5', 'home', NULL, 'MF', 'ENG-Premier League', '2425',
           TIMESTAMP '2026-05-08 12:00:00')
        """
    )


def _run_gold(con) -> List[Dict[str, Any]]:
    sql = _translate(GOLD_PATH.read_text(encoding="utf-8"))
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestFctMatchRatingPipeline:

    def test_total_row_count(self, duck_conn):
        """5 silver rows → 5 gold rows (including NULL rating row)."""
        _seed(duck_conn)
        out = _run_gold(duck_conn)
        assert len(out) == 5, f"expected 5 rows, got {len(out)}: {out}"

    def test_rating_outlier_handled(self, duck_conn):
        """NULL rating rows pass through without dropping the row."""
        _seed(duck_conn)
        out = _run_gold(duck_conn)
        ratings = sorted(
            (float(r["rating"]) if r["rating"] is not None else None for r in out),
            key=lambda x: (x is None, x),
        )
        non_null = [v for v in ratings if v is not None]
        assert len(non_null) == 4, ratings
        for v in non_null:
            assert 0.1 <= v <= 10.0, f"out-of-range rating leaked: {v}"

    def test_orphan_player_handling(self, duck_conn):
        """Orphan players retain 'ss_<raw>' canonical fallback."""
        _seed(duck_conn)
        out = _run_gold(duck_conn)
        canonicals = {r["player_id"] for r in out}
        assert "ss_P4" in canonicals, canonicals
        assert "ss_P5" in canonicals, canonicals

    def test_resolved_canonical_present(self, duck_conn):
        """Resolved canonicals pass through to Gold."""
        _seed(duck_conn)
        out = _run_gold(duck_conn)
        canonicals = {r["player_id"] for r in out}
        assert {"fb_p1", "fb_p2", "fb_p3"} <= canonicals, canonicals

    def test_match_id_bridged_via_xref_match(self, duck_conn):
        """Match canonical IDs pass through verbatim."""
        _seed(duck_conn)
        out = _run_gold(duck_conn)
        match_ids = {r["match_id"] for r in out}
        assert match_ids == {"M_FBREF_HEX"}, match_ids

    def test_orphan_match_falls_back_to_sofascore_prefix(self, duck_conn):
        """Unbridged 'sofascore_<id>' match_id passes through intact."""
        _seed(duck_conn)
        duck_conn.execute(
            """
            INSERT INTO silver_sofascore_player_ratings VALUES
              ('sofascore_M_SS_ORPHAN', 'ss_P9', 'home', 7.0, 'MF', 'ENG-Premier League', '2425',
               TIMESTAMP '2026-05-08 12:00:00')
            """
        )
        out = _run_gold(duck_conn)
        orphan_ids = {
            r["match_id"] for r in out
            if r["match_id"] == "sofascore_M_SS_ORPHAN"
        }
        assert orphan_ids == {"sofascore_M_SS_ORPHAN"}, (
            [r["match_id"] for r in out]
        )

    def test_canonical_trio_populated(self, duck_conn):
        _seed(duck_conn)
        out = _run_gold(duck_conn)
        for r in out:
            assert r["rating_id"], r
            assert r["rating_source"] == "sofascore", r
            assert r["rating_version"] == "v1", r

    def test_team_side_present(self, duck_conn):
        _seed(duck_conn)
        out = _run_gold(duck_conn)
        for r in out:
            assert r["team_side"] in {"home", "away"}, r

    def test_pk_uniqueness(self, duck_conn):
        _seed(duck_conn)
        out = _run_gold(duck_conn)
        pks = [r["rating_id"] for r in out]
        assert len(pks) == len(set(pks)), pks
