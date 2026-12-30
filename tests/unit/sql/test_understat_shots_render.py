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


def _shot(**overrides: Any) -> Dict[str, Any]:
    row: Dict[str, Any] = {
        "shot_id": 1001,
        "game_id": 500,
        "team": "Liverpool",
        "player": "Mohamed Salah",
        "player_id": 11,
        "assist_player": None,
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
    }
    row.update(overrides)
    return row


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


def _run(duck_conn, shots: List[Dict[str, Any]], overrides: Dict[str, List[Dict[str, Any]]] | None = None) -> Dict[str, Dict[str, Any]]:
    fixtures = _base_fixtures()
    fixtures["bronze_understat_shots"] = shots
    if overrides:
        fixtures.update(overrides)
    for tbl, rows in fixtures.items():
        _seed(duck_conn, tbl, rows)

    sql = _translate_trino_to_duckdb(_read_sql())
    cur = duck_conn.execute(sql)
    cols = [d[0] for d in cur.description]
    return {r[cols.index("shot_id")]: dict(zip(cols, r)) for r in cur.fetchall()}


def test_no_retired_xref_references():
    body = _strip_comments(_read_sql())
    assert "iceberg.silver.xref_" not in body
    assert "CREATE TABLE" not in body.upper()
    assert re.search(r"'us_'\s*\|\|\s*lower", body, re.IGNORECASE)


def test_partition_keys_last():
    sql = _strip_comments(_read_sql()).lower()
    assert sql.rfind("sn.league") < sql.rfind("sn.season")


def test_executes_source_scoped_ids_and_assist_fallback(duck_conn):
    rows = _run(
        duck_conn,
        [
            _shot(
                shot_id=1001,
                assist_player="Cody Gakpo",
                assist_player_id=None,
                body_part="Left Foot",
                situation="Open Play",
                result="Goal",
            ),
            _shot(
                shot_id=1002,
                player="Cody Gakpo",
                player_id=12,
                assist_player="Mohamed Salah",
                assist_player_id=11,
                body_part="Right Foot",
                situation="From Corner",
                result="Saved Shot",
            ),
        ],
    )

    assert len(rows) == 2
    assert rows["1001"]["team_id"] == "us_liverpool"
    assert rows["1001"]["player_id"] == "us_11"
    assert rows["1001"]["assist_player_id"] == "us_12"
    assert rows["1001"]["is_goal"] is True
    assert rows["1002"]["team_id"] == "us_liverpool"
    assert rows["1002"]["player_id"] == "us_12"
    assert rows["1002"]["assist_player_id"] == "us_11"
    assert rows["1002"]["is_goal"] is False


class TestEnumNormalization:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("Right Foot", "foot"),
            ("Left Foot", "foot"),
            ("Head", "head"),
            ("OtherBodyPart", "other"),
            ("Other Body Part", "other"),
            (None, None),
        ],
    )
    def test_body_part_normalization(self, duck_conn, raw, expected):
        rows = _run(duck_conn, [_shot(shot_id=1, body_part=raw)])
        assert rows["1"]["body_part"] == expected

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("Open Play", "open_play"),
            ("From Corner", "corner"),
            ("Direct Freekick", "free_kick"),
            ("Set Piece", "set_piece"),
            ("Penalty", "penalty"),
        ],
    )
    def test_situation_normalization(self, duck_conn, raw, expected):
        rows = _run(duck_conn, [_shot(shot_id=1, situation=raw)])
        assert rows["1"]["situation"] == expected

    @pytest.mark.parametrize(
        ("raw", "expected_result", "expected_is_goal"),
        [
            ("Goal", "goal", True),
            ("Own Goal", "own_goal", True),
            ("Saved Shot", "saved", False),
            ("Blocked Shot", "blocked", False),
            ("Missed Shot", "off_target", False),
            ("Shot On Post", "post", False),
        ],
    )
    def test_result_and_is_goal_normalization(
        self, duck_conn, raw, expected_result, expected_is_goal
    ):
        rows = _run(duck_conn, [_shot(shot_id=1, result=raw)])
        assert rows["1"]["result"] == expected_result
        assert rows["1"]["is_goal"] is expected_is_goal


class TestDedupAndPublicationFence:
    def test_dedup_keeps_latest_ingested_row(self, duck_conn):
        rows = _run(
            duck_conn,
            [
                _shot(shot_id=1, xg=0.10, _ingested_at="2025-09-01 00:00:00"),
                _shot(shot_id=1, xg=0.75, _ingested_at="2025-09-02 00:00:00"),
            ],
        )
        assert len(rows) == 1
        assert rows["1"]["xg"] == pytest.approx(0.75)

    def test_publication_fence_excludes_pending_and_wrong_batch(self, duck_conn):
        rows = _run(
            duck_conn,
            [
                _shot(shot_id=1, _batch_id="b1"),
                _shot(shot_id=2, _batch_id="b_stale"),
                _shot(shot_id=3, league="ESP-La Liga", season="2526", _batch_id="b_pending"),
                _shot(shot_id=4, league="ITA-Serie A", season="2425", _batch_id="b_legacy"),
            ],
            overrides={
                "ops_understat_ingest_manifest_v1": [
                    {
                        "contract_version": "understat-bronze-v2",
                        "league": _LEAGUE,
                        "season": _SEASON,
                        "batch_id": "b1",
                        "status": "complete",
                        "completed_at": "2025-09-01T01:00:00Z",
                        "attempt_id": "a1",
                    },
                    {
                        "contract_version": "understat-bronze-v2",
                        "league": "ESP-La Liga",
                        "season": "2526",
                        "batch_id": "b_pending",
                        "status": "pending",
                        "completed_at": "2025-09-01T02:00:00Z",
                        "attempt_id": "a2",
                    },
                ]
            },
        )
        assert set(rows) == {"1", "4"}


class TestAssistResolution:
    def test_native_id_wins_over_conflicting_name(self, duck_conn):
        rows = _run(
            duck_conn,
            [_shot(shot_id=1, assist_player="Cody Gakpo", assist_player_id=11)],
        )
        assert rows["1"]["assist_player_id"] == "us_11"

    def test_assist_name_fallback_is_case_insensitive(self, duck_conn):
        rows = _run(
            duck_conn,
            [_shot(shot_id=1, assist_player="cody gakpo", assist_player_id=None)],
        )
        assert rows["1"]["assist_player_id"] == "us_12"

    def test_unknown_assister_name_without_id_is_null(self, duck_conn):
        rows = _run(
            duck_conn,
            [_shot(shot_id=1, assist_player="Ghost Player", assist_player_id=None)],
        )
        assert rows["1"]["assist_player_id"] is None
