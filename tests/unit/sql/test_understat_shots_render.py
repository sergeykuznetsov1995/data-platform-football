"""Unit tests for ``dags/sql/silver/understat_shots.sql`` (decoupled from xref_* in #2903)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, List

import pytest


PROJECT_ROOT = Path(__file__).resolve().parents[3]
SQL_PATH = PROJECT_ROOT / "dags" / "sql" / "silver" / "understat_shots.sql"


pytestmark = pytest.mark.unit


def _read_sql() -> str:
    return SQL_PATH.read_text(encoding="utf-8")


def _strip_comments(sql: str) -> str:
    return "\n".join(
        line for line in sql.splitlines() if not line.lstrip().startswith("--")
    )


def _translate_trino_to_duckdb(sql: str) -> str:
    return (
        sql.replace("iceberg.bronze.", "bronze_")
        .replace("iceberg.silver.", "silver_")
        .replace("iceberg.ops.", "ops_")
    )


_TABLES: Dict[str, str] = {
    "bronze_understat_shots": """
        shot_id          BIGINT,
        game_id          BIGINT,
        team             VARCHAR,
        player           VARCHAR,
        player_id        BIGINT,
        assist_player    VARCHAR,
        assist_player_id BIGINT,
        minute           BIGINT,
        location_x       DOUBLE,
        location_y       DOUBLE,
        xg               DOUBLE,
        body_part        VARCHAR,
        situation        VARCHAR,
        result           VARCHAR,
        league           VARCHAR,
        season           VARCHAR,
        _ingested_at     TIMESTAMP,
        _batch_id        VARCHAR
    """,
    "bronze_understat_players": """
        player       VARCHAR,
        player_id    BIGINT,
        league       VARCHAR,
        season       VARCHAR,
        _ingested_at TIMESTAMP,
        _batch_id    VARCHAR
    """,
    "ops_understat_ingest_manifest_v1": """
        contract_version VARCHAR,
        league           VARCHAR,
        season           VARCHAR,
        batch_id         VARCHAR,
        status           VARCHAR,
        completed_at     VARCHAR,
        attempt_id       VARCHAR
    """,
}


@pytest.fixture(scope="session")
def duck_conn():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    yield con
    con.close()


def _seed(con, table: str, rows: List[Dict[str, Any]]) -> None:
    cols = [c.strip().split()[0] for c in _TABLES[table].strip().split(",") if c.strip()]
    con.execute(f"DROP TABLE IF EXISTS {table}")
    con.execute(f"CREATE TABLE {table} ({_TABLES[table]})")
    placeholders = ", ".join(["?"] * len(cols))
    insert_sql = f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({placeholders})"
    for row in rows:
        con.execute(insert_sql, [row.get(c) for c in cols])


_LEAGUE = "ENG-Premier League"
_SEASON = "2526"
_ING = "2025-09-01 00:00:00"


def _base_fixtures() -> Dict[str, List[Dict[str, Any]]]:
    return {
        "bronze_understat_players": [
            {
                "player": "Mohamed Salah",
                "player_id": 11,
                "league": _LEAGUE,
                "season": _SEASON,
                "_ingested_at": _ING,
                "_batch_id": "b1",
            },
            {
                "player": "Cody Gakpo",
                "player_id": 12,
                "league": _LEAGUE,
                "season": _SEASON,
                "_ingested_at": _ING,
                "_batch_id": "b1",
            },
        ],
        "ops_understat_ingest_manifest_v1": [
            {
                "contract_version": "understat-bronze-v2",
                "league": _LEAGUE,
                "season": _SEASON,
                "batch_id": "b1",
                "status": "complete",
                "completed_at": "2025-09-01T01:00:00Z",
                "attempt_id": "a1",
            }
        ],
    }


def test_no_retired_xref_references():
    body = _strip_comments(_read_sql())
    assert "iceberg.silver.xref_" not in body
    assert "CREATE TABLE" not in body.upper()
    assert re.search(r"'us_'\s*\|\|\s*lower", body, re.IGNORECASE)


def test_executes_source_scoped_ids_and_assist_fallback(duck_conn):
    fixtures = _base_fixtures()
    fixtures["bronze_understat_shots"] = [
        {
            "shot_id": 1001,
            "game_id": 500,
            "team": "Liverpool",
            "player": "Mohamed Salah",
            "player_id": 11,
            "assist_player": "Cody Gakpo",
            "assist_player_id": None,
            "minute": 42,
            "location_x": 0.91,
            "location_y": 0.48,
            "xg": 0.35,
            "body_part": "Left Foot",
            "situation": "Open Play",
            "result": "Goal",
            "league": _LEAGUE,
            "season": _SEASON,
            "_ingested_at": _ING,
            "_batch_id": "b1",
        },
        {
            "shot_id": 1002,
            "game_id": 500,
            "team": "Liverpool",
            "player": "Cody Gakpo",
            "player_id": 12,
            "assist_player": "Mohamed Salah",
            "assist_player_id": 11,
            "minute": 70,
            "location_x": 0.85,
            "location_y": 0.55,
            "xg": 0.12,
            "body_part": "Right Foot",
            "situation": "From Corner",
            "result": "Saved Shot",
            "league": _LEAGUE,
            "season": _SEASON,
            "_ingested_at": _ING,
            "_batch_id": "b1",
        },
    ]
    for tbl, rows in fixtures.items():
        _seed(duck_conn, tbl, rows)

    sql = _translate_trino_to_duckdb(_read_sql())
    cur = duck_conn.execute(sql)
    cols = [d[0] for d in cur.description]
    rows = {r[cols.index("shot_id")]: dict(zip(cols, r)) for r in cur.fetchall()}

    assert len(rows) == 2
    assert rows["1001"]["team_id"] == "us_liverpool"
    assert rows["1001"]["player_id"] == "us_11"
    assert rows["1001"]["assist_player_id"] == "us_12"
    assert rows["1001"]["is_goal"] is True
    assert rows["1002"]["team_id"] == "us_liverpool"
    assert rows["1002"]["player_id"] == "us_12"
    assert rows["1002"]["assist_player_id"] == "us_11"
    assert rows["1002"]["is_goal"] is False
