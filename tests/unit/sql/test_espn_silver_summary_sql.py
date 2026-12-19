"""ESPN Silver Summary family (#2704, epic #2702): 4 ``dags/sql/silver/espn_*.sql`` tables.

Production Trino SQL templates (``espn_matches``, ``espn_match_teams``,
``espn_match_lineups``, ``espn_match_events``) are transpiled by sqlglot to DuckDB
and executed over in-memory ``bronze.espn_*`` tables typed directly from the real
PyArrow contracts in ``scrapers/espn/bronze_schema.py``.

Covers:
- exact column names, order and Trino types against
  ``configs/medallion/espn_silver/core_schema.yaml`` (columns + raw_json + lineage);
- Silver Charter Layer A (``audit_file``) and Layer B (``audit_schema`` over canned
  Trino DESCRIBE + ``_silver_created_at``);
- golden end-to-end execution over recorded ESPN fixtures in ``tests/fixtures/espn/``
  parsed through ``scrapers.espn.{parsers,bronze_rows}``;
- 1-to-1 row preservation in ``espn_matches`` without business filters, partition-level
  edition date pick-up for ``SCHEDULED`` rows, and ``kickoff`` / ``season_year`` fallbacks;
- canonical deduplication ``(_ingested_at DESC, _source_fetched_at DESC, _batch_id DESC)``
  and NULL natural-key filtering across all 4 tables;
- parent fencing against ``bronze.espn_match`` (orphan removal + zero fan-out on
  duplicate parent rows);
- ``0..100`` percentage scaling of the 5 ``0..1`` team shares alongside ``possession_pct``,
  22 integer team counters, and Stage 1 / Stage 2 ``deep_stats_json`` envelope extraction;
- ``TRY_CAST`` conform of ``jersey_number`` / ``formation_place`` with ``*_raw`` twins,
  substitution minute parsing from ``substitutions_json`` (``$.subbedIn`` / ``$.subbedOut``
  objects, ``$.plays`` filtering out non-substitution plays, double sub in+out, fallback
  on ``sub_in`` / ``sub_out`` excluding ``'start'`` / ``'end'``), and 15 integer player stats;
- ``clock_display`` parsing into ``minute`` / ``added_minute`` and ``athlete_ids`` extraction
  into ``primary_athlete_id`` / ``secondary_athlete_id`` + ``athlete_ids_json``.
"""

from __future__ import annotations

import importlib.util
import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import yaml

from scrapers.espn import bronze_schema
from scrapers.espn.bronze_rows import (
    MOVED,
    WITHDRAWN,
    BatchStamp,
    RawRef,
    event_rows,
    lineup_rows,
    match_row,
    team_stats_rows,
)
from scrapers.espn.models import (
    AgeClass,
    CapabilityState,
    Competition,
    Edition,
    EntityCapabilities,
    Gender,
    LegacyAliases,
)
from scrapers.espn.parsers import parse_scoreboards, parse_summary

pytestmark = pytest.mark.unit

sqlglot = pytest.importorskip("sqlglot")
duckdb = pytest.importorskip("duckdb")

ROOT = Path(__file__).resolve().parents[3]
SILVER_SQL_DIR = ROOT / "dags" / "sql" / "silver"
SCHEMA_PATH = ROOT / "configs" / "medallion" / "espn_silver" / "core_schema.yaml"
AUDIT_SCRIPT_PATH = ROOT / "scripts" / "audit_silver_charter.py"
FIXTURES_DIR = ROOT / "tests" / "fixtures" / "espn"
PROBES_DIR = FIXTURES_DIR / "probes"
BRONZE_SNAPSHOT_PATH = ROOT / "tests" / "fixtures" / "bronze_schemas.json"

SUMMARY_TABLES = (
    "espn_matches",
    "espn_match_teams",
    "espn_match_lineups",
    "espn_match_events",
)

EXPECTED_COLUMN_COUNTS = {
    "espn_matches": 66,
    "espn_match_teams": 49,
    "espn_match_lineups": 47,
    "espn_match_events": 33,
}

DUCKDB_TRINO_TYPES = {
    "VARCHAR": "varchar",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "DOUBLE": "double",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "TIMESTAMP": "timestamp(6)",
}

DEFAULT_RAW = RawRef(
    "s3://raw/espn/blobs/sha256/ab/ab.json.gz",
    "ab" * 32,
    datetime(2026, 9, 25, 10, 0, 0, tzinfo=timezone.utc),
)
DEFAULT_STAMP = BatchStamp("batch-001", datetime(2026, 9, 25, 11, 0, 0))


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        "audit_silver_charter_2704_espn_summary", AUDIT_SCRIPT_PATH
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
CORE_SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding="utf-8"))


def _arrow_to_duckdb_type(arrow_type: pa.DataType) -> str:
    if pa.types.is_string(arrow_type):
        return "VARCHAR"
    if pa.types.is_int32(arrow_type):
        return "INTEGER"
    if pa.types.is_int64(arrow_type):
        return "BIGINT"
    if pa.types.is_float64(arrow_type):
        return "DOUBLE"
    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"
    if pa.types.is_date32(arrow_type):
        return "DATE"
    if pa.types.is_timestamp(arrow_type):
        return "TIMESTAMP"
    raise AssertionError(f"Unsupported Arrow type: {arrow_type}")


BRONZE_TABLE_DDL: dict[str, list[tuple[str, str]]] = {
    name: [(field.name, _arrow_to_duckdb_type(field.type)) for field in schema]
    for name, schema in bronze_schema.TABLES.items()
}


class _FakeCursor:
    """Canned Trino DESCRIBE result for ``audit_schema`` (Layer B offline check)."""

    def __init__(self, cols: list[tuple[str, str]]):
        self._cols = cols

    def execute(self, sql: str) -> None:
        pass

    def fetchall(self) -> list[tuple[str, str]]:
        return self._cols


def _sql_path(table: str) -> Path:
    return SILVER_SQL_DIR / f"{table}.sql"


def _run_sql(
    table: str,
    *,
    matches: list[dict[str, Any]] = (),
    team_stats: list[dict[str, Any]] = (),
    lineups: list[dict[str, Any]] = (),
    events: list[dict[str, Any]] = (),
    where_clause: str | None = None,
) -> tuple[list[dict[str, Any]], list[tuple[str, str]]]:
    """Create typed bronze tables in DuckDB and run the transpiled Silver SELECT."""
    rows_by_bronze = {
        "espn_match": list(matches),
        "espn_team_stats": list(team_stats),
        "espn_match_lineup": list(lineups),
        "espn_match_events": list(events),
    }
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute("CREATE SCHEMA bronze")
        for bname, col_defs in BRONZE_TABLE_DDL.items():
            ddl = ", ".join(f'"{col}" {dtype}' for col, dtype in col_defs)
            con.execute(f"CREATE TABLE bronze.{bname} ({ddl})")
            brows = rows_by_bronze[bname]
            if brows:
                col_names = [col for col, _ in col_defs]
                quoted = ", ".join(f'"{c}"' for c in col_names)
                marks = ", ".join("?" for _ in col_names)
                con.executemany(
                    f"INSERT INTO bronze.{bname} ({quoted}) VALUES ({marks})",
                    [[row.get(c) for c in col_names] for row in brows],
                )
        raw_sql = _sql_path(table).read_text(encoding="utf-8")
        duck_sql = sqlglot.transpile(raw_sql, read="trino", write="duckdb")[0]
        duck_sql = duck_sql.replace("iceberg.bronze.", "bronze.")
        if where_clause:
            duck_sql = f"SELECT * FROM ({duck_sql}) AS silver_q WHERE {where_clause}"
        described = con.execute(f"DESCRIBE SELECT * FROM ({duck_sql})").fetchall()
        trino_cols = [(r[0], DUCKDB_TRINO_TYPES[r[1]]) for r in described]
        cur = con.execute(duck_sql)
        names = [d[0] for d in cur.description]
        out = [dict(zip(names, values)) for values in cur.fetchall()]
    finally:
        con.close()
    return out, trino_cols


def _build_scope(
    *,
    espn_id: int,
    slug: str,
    year: int,
    start: date,
    end: date,
) -> tuple[Competition, Edition]:
    edition = Edition(
        year,
        f"{slug} {year}",
        start,
        end,
        True,
        EntityCapabilities(
            CapabilityState.PROVEN, CapabilityState.UNKNOWN, CapabilityState.UNKNOWN
        ),
        (),
    )
    competition = Competition(
        espn_id,
        slug,
        f"Competition {slug}",
        Gender.MALE,
        AgeClass.SENIOR,
        True,
        (edition,),
        ("detail.gender=MALE",),
        ("manual: senior",),
        LegacyAliases(f"LEG-{slug}", (), {year: (str(year),)}),
    )
    return competition, edition


def _parse_recorded_summary(
    probe_name: str,
    *,
    start: date | None = None,
    end: date | None = None,
    raw: RawRef = DEFAULT_RAW,
    stamp: BatchStamp = DEFAULT_STAMP,
) -> dict[str, Any]:
    """Parse a saved ESPN Summary probe into native Bronze table rows."""
    raw_bytes = (PROBES_DIR / probe_name).read_bytes()
    payload = json.loads(raw_bytes)
    header = payload["header"]
    comp_raw = header["competitions"][0]
    year = int(header["season"]["year"])
    ed_start = start or date(year, 8, 1)
    ed_end = end or date(year + 1, 5, 31)
    scoreboard = {
        "leagues": [{"id": header["league"]["id"], "slug": header["league"]["slug"]}],
        "events": [
            {
                "id": header["id"],
                "date": comp_raw["date"],
                "season": {"year": year},
                "status": comp_raw["status"],
                "competitions": [
                    {
                        "competitors": [
                            {
                                "homeAway": side["homeAway"],
                                "score": side.get("score"),
                                "team": {
                                    "id": side["team"]["id"],
                                    "displayName": side["team"]["displayName"],
                                },
                            }
                            for side in comp_raw["competitors"]
                        ]
                    }
                ],
            }
        ],
    }
    competition, edition = _build_scope(
        espn_id=int(header["league"]["id"]),
        slug=header["league"]["slug"],
        year=year,
        start=ed_start,
        end=ed_end,
    )
    (sched_event,) = parse_scoreboards(
        [json.dumps(scoreboard, separators=(",", ":")).encode()],
        competition=competition,
        edition=edition,
        query_start=min(ed_start, date(year, 1, 1)),
        query_end=max(ed_end, date(year + 1, 12, 31)),
    )
    summary = parse_summary(
        raw_bytes, competition=competition, edition=edition, event=sched_event
    )
    kwargs = {"raw": raw, "stamp": stamp}
    return {
        "match": match_row(sched_event, summary, **kwargs),
        "team_stats": team_stats_rows(sched_event, summary, **kwargs),
        "lineups": lineup_rows(sched_event, summary, **kwargs),
        "events": event_rows(sched_event, summary, **kwargs),
    }


def _base_match(**overrides: Any) -> dict[str, Any]:
    row = {col: None for col, _ in BRONZE_TABLE_DDL["espn_match"]}
    row.update(
        {
            "competition_slug": "eng.1",
            "season_year": 2025,
            "event_id": 700001,
            "kickoff": datetime(2025, 8, 16, 14, 0, 0),
            "kickoff_confirmed": True,
            "status": "STATUS_FULL_TIME",
            "status_map_version": "espn-status-v1",
            "terminal": True,
            "played_final": True,
            "terminal_nonplayed": False,
            "home_team_id": 359,
            "home_team": "Arsenal",
            "away_team_id": 331,
            "away_team": "Brighton",
            "home_score": 2,
            "away_score": 1,
            "season_start_date": date(2025, 8, 1),
            "season_end_date": date(2026, 5, 25),
            "disposition": "captured",
            "anomalies": "[]",
            "lineup_state": "captured",
            "team_stats_state": "captured",
            "events_state": "captured",
            "deep_state": "pending",
            "parse_state": "ok",
            "_source": "espn",
            "_ingested_at": datetime(2026, 9, 25, 11, 0, 0),
            "_batch_id": "b-100",
            "_source_fetched_at": datetime(2026, 9, 25, 10, 0, 0),
            "raw_uri": "s3://raw/espn/m1.json.gz",
            "raw_sha256": "aa" * 32,
            "parser_version": "espn-summary-v1",
        }
    )
    row.update(overrides)
    return row


def _base_team_stats(**overrides: Any) -> dict[str, Any]:
    row = {col: None for col, _ in BRONZE_TABLE_DDL["espn_team_stats"]}
    for stat in bronze_schema.TEAM_STAT_COLUMNS:
        row[stat] = 10.0
    row.update(
        {
            "competition_slug": "eng.1",
            "season_year": 2025,
            "event_id": 700001,
            "team_id": 359,
            "team": "Arsenal",
            "home_away": "home",
            "formation": "4-3-3",
            "possession_pct": 58.4,
            "pass_pct": 0.865,
            "shot_pct": 0.42,
            "cross_pct": 0.25,
            "longball_pct": 0.55,
            "tackle_pct": 0.75,
            "total_shots": 14.0,
            "shots_on_target": 6.0,
            "team_stats_state": "captured",
            "deep_stats_json": None,
            "_source": "espn",
            "_ingested_at": datetime(2026, 9, 25, 11, 0, 0),
            "_batch_id": "b-100",
            "_source_fetched_at": datetime(2026, 9, 25, 10, 0, 0),
            "raw_uri": "s3://raw/espn/m1.json.gz",
            "raw_sha256": "aa" * 32,
            "parser_version": "espn-summary-v1",
        }
    )
    row.update(overrides)
    return row


def _base_lineup(**overrides: Any) -> dict[str, Any]:
    row = {col: None for col, _ in BRONZE_TABLE_DDL["espn_match_lineup"]}
    for stat in bronze_schema.LINEUP_STAT_COLUMNS:
        row[stat] = 0.0
    row.update(
        {
            "competition_slug": "eng.1",
            "season_year": 2025,
            "event_id": 700001,
            "team_id": 359,
            "team": "Arsenal",
            "home_away": "home",
            "athlete_id": 203669,
            "player": "Martin Odegaard",
            "jersey": "8",
            "position": "Midfielder",
            "formation_place": "10",
            "starter": True,
            "subbed_in": False,
            "subbed_out": False,
            "sub_in": "start",
            "sub_out": "end",
            "replaced_athlete_id": None,
            "appearances": 1.0,
            "total_goals": 1.0,
            "substitutions_json": '{"subbedIn":false,"subbedOut":false}',
            "lineup_anomaly": False,
            "deep_stats_json": None,
            "_source": "espn",
            "_ingested_at": datetime(2026, 9, 25, 11, 0, 0),
            "_batch_id": "b-100",
            "_source_fetched_at": datetime(2026, 9, 25, 10, 0, 0),
            "raw_uri": "s3://raw/espn/m1.json.gz",
            "raw_sha256": "aa" * 32,
            "parser_version": "espn-summary-v1",
        }
    )
    row.update(overrides)
    return row


def _base_event(**overrides: Any) -> dict[str, Any]:
    row = {col: None for col, _ in BRONZE_TABLE_DDL["espn_match_events"]}
    row.update(
        {
            "competition_slug": "eng.1",
            "season_year": 2025,
            "event_id": 700001,
            "kind": "key_event",
            "event_key": "play-10",
            "play_id": "play-10",
            "sequence": 10,
            "period": 1,
            "clock_value": 2820.0,
            "clock_display": "45'+2'",
            "team_id": 359,
            "athlete_ids": "[203669,269844]",
            "type_id": "70",
            "type_text": "Goal",
            "text": "Goal!",
            "x": 88.5,
            "y": 50.0,
            "scoring_play": True,
            "red_card": False,
            "yellow_card": False,
            "penalty_kick": False,
            "own_goal": False,
            "home_score": 1,
            "away_score": 0,
            "_source": "espn",
            "_ingested_at": datetime(2026, 9, 25, 11, 0, 0),
            "_batch_id": "b-100",
            "_source_fetched_at": datetime(2026, 9, 25, 10, 0, 0),
            "raw_uri": "s3://raw/espn/m1.json.gz",
            "raw_sha256": "aa" * 32,
            "parser_version": "espn-summary-v1",
        }
    )
    row.update(overrides)
    return row


# --------------------------------------------------------------------------- schema & charter


@pytest.mark.parametrize("table", SUMMARY_TABLES)
def test_schema_matches_core_schema_yaml_columns_order_and_types(table: str) -> None:
    _, trino_cols = _run_sql(table)
    spec = CORE_SCHEMA["tables"][table]
    expected = [(c["name"], c["type"].lower()) for c in spec["columns"]]
    expected += [(r["name"], r.get("type", "VARCHAR").lower()) for r in spec["raw_json"]]
    expected += [(c["name"], c["type"].lower()) for c in CORE_SCHEMA["lineage_columns"]]

    assert len(expected) == EXPECTED_COLUMN_COUNTS[table]
    assert [name for name, _ in trino_cols] == [name for name, _ in expected]
    assert trino_cols == expected


@pytest.mark.parametrize("table", SUMMARY_TABLES)
def test_charter_layer_a_and_layer_b_compliant(table: str) -> None:
    assert AUDIT.audit_file(_sql_path(table)) == []
    _, trino_cols = _run_sql(table)
    cursor = _FakeCursor(trino_cols + [("_silver_created_at", "timestamp(6)")])
    assert AUDIT.audit_schema(cursor, table) == []


def test_bronze_schema_snapshot_matches_arrow_contracts() -> None:
    snapshot_tables = json.loads(BRONZE_SNAPSHOT_PATH.read_text(encoding="utf-8"))[
        "tables"
    ]
    for bname, col_defs in BRONZE_TABLE_DDL.items():
        expected = {
            col: DUCKDB_TRINO_TYPES[dtype] for col, dtype in sorted(col_defs)
        }
        assert snapshot_tables[f"bronze.{bname}"]["columns"] == expected


# --------------------------------------------------------------------------- golden recorded fixtures


def test_recorded_summary_corpus_end_to_end_across_all_4_tables() -> None:
    corpus = [
        _parse_recorded_summary(
            "summary_eng1_2020.json",
            start=date(2020, 9, 12),
            end=date(2021, 5, 23),
        ),
        _parse_recorded_summary(
            "summary_ger2_2016.json",
            start=date(2016, 8, 5),
            end=date(2017, 5, 21),
        ),
        _parse_recorded_summary(
            "summary_eng1_2010.json",
            start=date(2010, 8, 14),
            end=date(2011, 5, 22),
        ),
        _parse_recorded_summary(
            "summary_fifaworld_2010.json",
            start=date(2010, 6, 11),
            end=date(2010, 7, 11),
        ),
        _parse_recorded_summary(
            "summary_gua1_2026_no_roster.json",
            start=date(2026, 7, 19),
            end=date(2027, 5, 31),
        ),
        _parse_recorded_summary(
            "summary_jpn1_2026_ten_starters.json",
            start=date(2026, 2, 6),
            end=date(2026, 12, 6),
        ),
        _parse_recorded_summary(
            "summary_arg2_2026_contradictory_flag.json",
            start=date(2026, 2, 1),
            end=date(2026, 11, 30),
        ),
    ]
    all_matches = [item["match"] for item in corpus]
    all_teams = [row for item in corpus for row in item["team_stats"]]
    all_lineups = [row for item in corpus for row in item["lineups"]]
    all_events = [row for item in corpus for row in item["events"]]

    silver_matches, _ = _run_sql("espn_matches", matches=all_matches)
    silver_teams, _ = _run_sql(
        "espn_match_teams", matches=all_matches, team_stats=all_teams
    )
    silver_lineups, _ = _run_sql(
        "espn_match_lineups", matches=all_matches, lineups=all_lineups
    )
    silver_events, _ = _run_sql(
        "espn_match_events", matches=all_matches, events=all_events
    )

    assert len(silver_matches) == len(all_matches) == 7
    assert len(silver_teams) == len(all_teams)
    assert len(silver_lineups) == len(all_lineups)
    assert len(silver_events) == len(all_events)

    matches_by_id = {r["event_id"]: r for r in silver_matches}

    # eng.1 2020/21: cross-year slug '2021', Arsenal 2-0 Brighton
    m_eng20 = matches_by_id[578281]
    assert m_eng20["season_slug"] == "2021"
    assert m_eng20["match_date"] == m_eng20["kickoff_utc"].date()
    assert (m_eng20["home_score"], m_eng20["away_score"]) == (2, 0)
    assert m_eng20["has_lineup"] is True
    assert m_eng20["has_team_stats"] is True
    assert m_eng20["has_events"] is True
    assert m_eng20["has_deep_completed"] is False
    assert m_eng20["is_duplicate_edition"] is False

    # eng.1 2010/11: referee & officials_json preserved
    m_eng10 = matches_by_id[292828]
    assert m_eng10["season_slug"] == "1011"
    assert m_eng10["referee_name"] == "Peter Walton"
    assert m_eng10["officials_json"] is not None
    assert "Peter Walton" in m_eng10["officials_json"]

    # fifa.world 2010: calendar-year slug '2010', valid_empty lineup, captured stats
    m_wc10 = matches_by_id[264031]
    assert m_wc10["season_slug"] == "2010"
    assert m_wc10["has_lineup"] is False
    assert m_wc10["has_team_stats"] is True
    assert m_wc10["has_events"] is True

    # gua.1: valid_empty lineup and team_stats, events captured
    m_gua = matches_by_id[401879625]
    assert m_gua["season_slug"] == "2627"
    assert m_gua["disposition"] == "valid_empty"
    assert m_gua["has_lineup"] is False
    assert m_gua["has_team_stats"] is False
    assert m_gua["has_events"] is True

    # jpn.1: lineup_anomaly preserved in anomalies_json and team-scoped in lineups
    m_jpn = matches_by_id[401877180]
    assert m_jpn["season_slug"] == "2026"
    assert m_jpn["disposition"] == "lineup_anomaly"
    assert json.loads(m_jpn["anomalies_json"]) == ["starters_not_11"]
    jpn_lineups = [r for r in silver_lineups if r["event_id"] == 401877180]
    assert {r["team_id"] for r in jpn_lineups if r["lineup_anomaly"]} == {3384}

    # ger.2 2016/17: real stoppage-time substitution "90'+3'" recovered from substitutions_json
    # while non-substitution plays (goal at "77'", yellow card at "52'") are ignored!
    ger_lineups = {
        r["player_name"]: r for r in silver_lineups if r["event_id"] == 456996
    }
    zulj = ger_lineups["Robert Zulj"]
    assert zulj["starter"] is True
    assert zulj["sub_in_minute"] is None and zulj["sub_in_added_minute"] is None
    assert zulj["sub_in_raw"] == "start"
    assert zulj["sub_out_minute"] == 90 and zulj["sub_out_added_minute"] == 3
    assert zulj["sub_out_raw"] == "93"
    assert zulj["replaced_athlete_id"] == 216080

    rapp = ger_lineups["Nicolai Rapp"]
    assert rapp["starter"] is False
    assert rapp["sub_in_minute"] == 90 and rapp["sub_in_added_minute"] == 3
    assert rapp["sub_in_raw"] == "93"
    assert rapp["sub_out_minute"] is None and rapp["sub_out_added_minute"] is None
    assert rapp["sub_out_raw"] == "end"
    assert rapp["replaced_athlete_id"] == 150652

    bolly = ger_lineups["Mathis Bolly"]
    assert bolly["sub_out_minute"] == 69 and bolly["sub_out_added_minute"] is None

    # arg.2 contradictory_flags: starter with contradictory subbed_in=True keeps NULL sub_in_minute
    arg_contradictory = [
        r
        for r in silver_lineups
        if r["event_id"] == 401844030 and r["starter"] is True and r["subbed_in"] is True
    ]
    assert arg_contradictory
    for r in arg_contradictory:
        assert r["sub_in_minute"] is None
        assert r["sub_in_added_minute"] is None
        assert r["sub_in_raw"] == "start"

    # All percentage columns across recorded team_stats lie in [0, 100]
    pct_cols = (
        "possession_pct",
        "pass_pct",
        "shot_pct",
        "cross_pct",
        "longball_pct",
        "tackle_pct",
    )
    for trow in silver_teams:
        for col in pct_cols:
            if trow[col] is not None:
                assert 0.0 <= trow[col] <= 100.0, (trow["event_id"], col, trow[col])

    # Recorded events include stoppage-time clocks and multi-participant athlete_ids
    stoppage_events = [r for r in silver_events if r["added_minute"] is not None]
    assert stoppage_events
    assert all(r["minute"] in {45, 90, 105, 120} for r in stoppage_events)
    assisted_events = [
        r for r in silver_events if r["secondary_athlete_id"] is not None
    ]
    assert assisted_events
    for ev in assisted_events:
        parsed_ids = json.loads(ev["athlete_ids_json"])
        assert ev["primary_athlete_id"] == parsed_ids[0]
        assert ev["secondary_athlete_id"] == parsed_ids[1]


def test_recorded_scoreboard_scheduled_and_unconfirmed_kickoff_preserved() -> None:
    raw_bytes = (PROBES_DIR / "all_scoreboard_event_timevalid_false.json").read_bytes()
    raw_scoreboard = json.loads(raw_bytes)
    scoreboard = {
        "leagues": [{"id": "730", "slug": "ita.1"}],
        "events": raw_scoreboard["events"],
    }
    competition, edition = _build_scope(
        espn_id=730,
        slug="ita.1",
        year=2025,
        start=date(2025, 8, 1),
        end=date(2026, 10, 31),
    )
    (sched_row,) = parse_scoreboards(
        [json.dumps(scoreboard, separators=(",", ":")).encode()],
        competition=competition,
        edition=edition,
        query_start=date(2025, 1, 1),
        query_end=date(2026, 12, 31),
    )
    b_match = match_row(
        sched_row, None, raw=DEFAULT_RAW, stamp=DEFAULT_STAMP
    )
    out, _ = _run_sql("espn_matches", matches=[b_match])
    assert len(out) == 1
    row = out[0]
    assert row["event_id"] == 732409
    assert row["status"] == "STATUS_SCHEDULED"
    assert row["kickoff_confirmed"] is False
    assert row["has_lineup"] is False
    assert row["has_team_stats"] is False
    assert row["has_events"] is False
    assert row["has_deep_completed"] is False


# --------------------------------------------------------------------------- espn_matches rules


def test_espn_matches_preserves_all_dispositions_and_flags_without_filtering() -> None:
    rows_in = [
        _base_match(event_id=1, played_final=True, deep_state="completed"),
        _base_match(
            event_id=2,
            status="STATUS_SCHEDULED",
            terminal=False,
            played_final=False,
            home_score=None,
            away_score=None,
            disposition=None,
            lineup_state="pending",
            team_stats_state="pending",
            events_state="pending",
            season_start_date=None,
            season_end_date=None,
        ),
        _base_match(
            event_id=3,
            status="STATUS_POSTPONED",
            terminal=True,
            played_final=False,
            terminal_nonplayed=True,
            home_score=None,
            away_score=None,
            disposition=None,
            lineup_state="pending",
            team_stats_state="pending",
            events_state="pending",
        ),
        _base_match(
            event_id=4,
            played_final=False,
            terminal=False,
            disposition=WITHDRAWN,
            lineup_state="pending",
            team_stats_state="pending",
            events_state="pending",
        ),
        _base_match(
            event_id=5,
            played_final=False,
            terminal=False,
            disposition=MOVED,
            lineup_state="pending",
            team_stats_state="pending",
            events_state="pending",
        ),
        _base_match(
            event_id=6,
            duplicate_of="eng.1:2025",
            competition_slug="uefa.super_cup",
        ),
    ]
    out, _ = _run_sql("espn_matches", matches=rows_in)
    assert len(out) == 6
    by_id = {r["event_id"]: r for r in out}

    assert by_id[1]["has_deep_completed"] is True
    assert by_id[1]["is_duplicate_edition"] is False

    assert by_id[2]["status"] == "STATUS_SCHEDULED"
    assert by_id[2]["has_lineup"] is False
    assert by_id[2]["has_team_stats"] is False
    assert by_id[2]["has_events"] is False

    assert by_id[3]["terminal_nonplayed"] is True
    assert by_id[4]["disposition"] == "withdrawn"
    assert by_id[5]["disposition"] == "moved"
    assert by_id[6]["duplicate_of"] == "eng.1:2025"
    assert by_id[6]["is_duplicate_edition"] is True


def test_espn_matches_season_slug_partition_pickup_and_fallbacks() -> None:
    rows_in = [
        # Partition A ('eng.1', 2026): Match 10 played (has edition dates 2026..2027),
        # Match 11 SCHEDULED in Sep 2026 (NULL dates; must pick up '2627' from partition A,
        # while keeping its own season_start_date / season_end_date NULL).
        _base_match(
            competition_slug="eng.1",
            season_year=2026,
            event_id=10,
            kickoff=datetime(2026, 8, 15, 14, 0, 0),
            season_start_date=date(2026, 8, 1),
            season_end_date=date(2027, 5, 30),
        ),
        _base_match(
            competition_slug="eng.1",
            season_year=2026,
            event_id=11,
            status="STATUS_SCHEDULED",
            played_final=False,
            kickoff=datetime(2026, 9, 12, 14, 0, 0),
            season_start_date=None,
            season_end_date=None,
        ),
        # Partition B ('ned.1', 2005): all SCHEDULED (NULL dates), kickoffs span 2005 and 2006 -> '0506'
        _base_match(
            competition_slug="ned.1",
            season_year=2005,
            event_id=20,
            season_start_date=None,
            season_end_date=None,
            kickoff=datetime(2005, 8, 20, 18, 0, 0),
        ),
        _base_match(
            competition_slug="ned.1",
            season_year=2005,
            event_id=21,
            season_start_date=None,
            season_end_date=None,
            kickoff=datetime(2006, 4, 10, 18, 0, 0),
        ),
        # Partition C ('usa.1', 2026): all SCHEDULED (NULL dates), kickoffs all in 2026 -> '2026'
        _base_match(
            competition_slug="usa.1",
            season_year=2026,
            event_id=30,
            season_start_date=None,
            season_end_date=None,
            kickoff=datetime(2026, 3, 7, 20, 0, 0),
        ),
        _base_match(
            competition_slug="usa.1",
            season_year=2026,
            event_id=31,
            season_start_date=None,
            season_end_date=None,
            kickoff=datetime(2026, 10, 18, 20, 0, 0),
        ),
        # Partition D ('cup.1', 2026): NULL dates and NULL kickoff -> fallback to season_year '2026'
        _base_match(
            competition_slug="cup.1",
            season_year=2026,
            event_id=40,
            season_start_date=None,
            season_end_date=None,
            kickoff=None,
        ),
        # Partition E ('bra.1', 2026): explicit same-year edition dates -> '2026'
        _base_match(
            competition_slug="bra.1",
            season_year=2026,
            event_id=50,
            season_start_date=date(2026, 3, 28),
            season_end_date=date(2026, 12, 6),
        ),
    ]
    out, _ = _run_sql("espn_matches", matches=rows_in)
    by_id = {r["event_id"]: r for r in out}

    assert by_id[10]["season_slug"] == "2627"
    assert by_id[11]["season_slug"] == "2627"
    assert by_id[11]["season_start_date"] is None
    assert by_id[11]["season_end_date"] is None

    assert by_id[20]["season_slug"] == "0506"
    assert by_id[21]["season_slug"] == "0506"
    assert by_id[30]["season_slug"] == "2026"
    assert by_id[31]["season_slug"] == "2026"
    assert by_id[40]["season_slug"] == "2026"
    assert by_id[40]["match_date"] is None
    assert by_id[50]["season_slug"] == "2026"

    # Incremental C4 outer partition filter yields identical results without cross-partition bleed
    scoped, _ = _run_sql(
        "espn_matches",
        matches=rows_in,
        where_clause="competition_slug = 'eng.1' AND season_year = 2026",
    )
    assert {r["event_id"]: r["season_slug"] for r in scoped} == {10: "2627", 11: "2627"}


# --------------------------------------------------------------------------- dedup & fencing


def test_canonical_dedup_order_and_null_natural_keys_dropped() -> None:
    t1 = datetime(2026, 9, 25, 10, 0, 0)
    t2 = datetime(2026, 9, 25, 11, 0, 0)
    f1 = datetime(2026, 9, 25, 9, 0, 0)
    f2 = datetime(2026, 9, 25, 9, 30, 0)

    matches = [
        # Key 100: latest _ingested_at wins (and beats NULL _ingested_at)
        _base_match(event_id=100, venue="Null Ingest", _ingested_at=None, _batch_id="b-999"),
        _base_match(event_id=100, venue="Old Ingest", _ingested_at=t1, _batch_id="b-200"),
        _base_match(event_id=100, venue="New Ingest", _ingested_at=t2, _batch_id="b-100"),
        # Key 101: tied _ingested_at -> latest _source_fetched_at wins
        _base_match(
            event_id=101,
            venue="Old Fetch",
            _ingested_at=t2,
            _source_fetched_at=f1,
            _batch_id="b-900",
        ),
        _base_match(
            event_id=101,
            venue="New Fetch",
            _ingested_at=t2,
            _source_fetched_at=f2,
            _batch_id="b-100",
        ),
        # Key 102: tied _ingested_at and _source_fetched_at -> highest _batch_id wins
        _base_match(
            event_id=102,
            venue="Low Batch",
            _ingested_at=t2,
            _source_fetched_at=f2,
            _batch_id="b-100",
        ),
        _base_match(
            event_id=102,
            venue="High Batch",
            _ingested_at=t2,
            _source_fetched_at=f2,
            _batch_id="b-200",
        ),
        # Invalid NULL natural keys -> dropped
        _base_match(competition_slug=None, event_id=103),
        _base_match(season_year=None, event_id=104),
        _base_match(event_id=None),
    ]
    out_m, _ = _run_sql("espn_matches", matches=matches)
    assert {r["event_id"]: r["venue_name"] for r in out_m} == {
        100: "New Ingest",
        101: "New Fetch",
        102: "High Batch",
    }

    # Same canonical dedup + NULL key drop on teams, lineups, events
    parent = [_base_match(event_id=700001)]
    teams = [
        _base_team_stats(_ingested_at=t1, _source_fetched_at=f2, _batch_id="b-1", formation="4-4-2"),
        _base_team_stats(_ingested_at=t2, _source_fetched_at=f1, _batch_id="b-1", formation="4-2-3-1"),
        _base_team_stats(_ingested_at=t2, _source_fetched_at=f2, _batch_id="b-1", formation="4-3-3"),
        _base_team_stats(_ingested_at=t2, _source_fetched_at=f2, _batch_id="b-2", formation="3-4-3"),
        _base_team_stats(team_id=None, formation="bad"),
    ]
    out_t, _ = _run_sql("espn_match_teams", matches=parent, team_stats=teams)
    assert len(out_t) == 1 and out_t[0]["formation"] == "3-4-3"

    lineups = [
        _base_lineup(_ingested_at=t2, _source_fetched_at=f2, _batch_id="b-1", jersey="7"),
        _base_lineup(_ingested_at=t2, _source_fetched_at=f2, _batch_id="b-2", jersey="8"),
        _base_lineup(athlete_id=None, jersey="99"),
    ]
    out_l, _ = _run_sql("espn_match_lineups", matches=parent, lineups=lineups)
    assert len(out_l) == 1 and out_l[0]["jersey_number"] == 8

    events = [
        _base_event(_ingested_at=t2, _source_fetched_at=f2, _batch_id="b-1", text="Old"),
        _base_event(_ingested_at=t2, _source_fetched_at=f2, _batch_id="b-2", text="New"),
        _base_event(kind=None, text="Bad kind"),
        _base_event(event_key=None, text="Bad key"),
    ]
    out_e, _ = _run_sql("espn_match_events", matches=parent, events=events)
    assert len(out_e) == 1 and out_e[0]["text"] == "New"


def test_parent_fencing_drops_orphans_and_prevents_duplicate_parent_fanout() -> None:
    # Duplicate parent rows for 700001 in bronze.espn_match; no parent for 999999 or wrong season/slug
    parents = [
        _base_match(event_id=700001, _batch_id="b-1"),
        _base_match(event_id=700001, _batch_id="b-2"),
    ]
    teams = [
        _base_team_stats(event_id=700001, team_id=359),
        _base_team_stats(event_id=999999, team_id=359),  # in-flight orphan event_id
        _base_team_stats(event_id=700001, season_year=2024, team_id=359),  # wrong season_year
        _base_team_stats(event_id=700001, competition_slug="esp.1", team_id=359),  # wrong slug
    ]
    lineups = [
        _base_lineup(event_id=700001, athlete_id=203669),
        _base_lineup(event_id=999999, athlete_id=203669),
        _base_lineup(event_id=700001, season_year=2024, athlete_id=203669),
    ]
    events = [
        _base_event(event_id=700001, event_key="play-1"),
        _base_event(event_id=999999, event_key="play-2"),
        _base_event(event_id=700001, competition_slug="esp.1", event_key="play-3"),
    ]

    out_t, _ = _run_sql("espn_match_teams", matches=parents, team_stats=teams)
    out_l, _ = _run_sql("espn_match_lineups", matches=parents, lineups=lineups)
    out_e, _ = _run_sql("espn_match_events", matches=parents, events=events)

    assert [r["event_id"] for r in out_t] == [700001]
    assert [r["event_id"] for r in out_l] == [700001]
    assert [r["event_id"] for r in out_e] == [700001]


# --------------------------------------------------------------------------- espn_match_teams


def test_espn_match_teams_pct_scale_counters_and_deep_envelopes() -> None:
    parents = [_base_match(event_id=700001), _base_match(event_id=700002)]
    stage1_env = json.dumps(
        {
            "parser_version": "espn-deep-v2",
            "has_xg": None,
            "statistics": {"splits": {"categories": []}},
            "manifest": [{"raw_uri": "s3://raw/espn/p1.json.gz"}],
            "players_state": "pending",
        }
    )
    stage2_env = json.dumps(
        {
            "parser_version": "espn-deep-v2",
            "has_xg": True,
            "statistics": {"splits": {"categories": []}},
            "manifest": [{"raw_uri": "s3://raw/espn/p1.json.gz"}],
            "players_state": "completed",
            "unused": [228298, 241187],
            "roster_manifest": [{"team_id": 331, "raw_uri": "s3://raw/espn/r1.json.gz"}],
        }
    )
    no_xg_env = json.dumps(
        {
            "parser_version": "espn-deep-v2",
            "has_xg": False,
            "players_state": "not_applicable",
            "manifest": [],
        }
    )
    teams = [
        _base_team_stats(
            event_id=700001,
            team_id=359,
            home_away="home",
            possession_pct=61.2,
            pass_pct=0.875,
            shot_pct=0.5,
            cross_pct=0.2,
            longball_pct=0.625,
            tackle_pct=None,
            total_shots=16.0,
            yellow_cards=2.0,
            deep_stats_json=stage1_env,
        ),
        _base_team_stats(
            event_id=700001,
            team_id=331,
            team="Brighton",
            home_away="away",
            possession_pct=38.8,
            pass_pct=0.79,
            shot_pct=0.25,
            cross_pct=0.0,
            longball_pct=1.0,
            tackle_pct=0.8,
            total_shots=8.0,
            deep_stats_json=stage2_env,
        ),
        _base_team_stats(
            event_id=700002,
            team_id=359,
            home_away="home",
            deep_stats_json=no_xg_env,
        ),
        _base_team_stats(
            event_id=700002,
            team_id=331,
            home_away="away",
            deep_stats_json=None,
        ),
    ]
    out, _ = _run_sql("espn_match_teams", matches=parents, team_stats=teams)
    by_key = {(r["event_id"], r["team_id"]): r for r in out}

    home1 = by_key[(700001, 359)]
    assert home1["side"] == "home" and home1["is_home"] is True
    assert home1["possession_pct"] == pytest.approx(61.2)
    assert home1["pass_pct"] == pytest.approx(87.5)
    assert home1["shot_pct"] == pytest.approx(50.0)
    assert home1["cross_pct"] == pytest.approx(20.0)
    assert home1["longball_pct"] == pytest.approx(62.5)
    assert home1["tackle_pct"] is None
    assert home1["total_shots"] == 16 and isinstance(home1["total_shots"], int)
    assert home1["yellow_cards"] == 2 and isinstance(home1["yellow_cards"], int)
    assert home1["has_deep_stats"] is True
    assert home1["deep_parser_version"] == "espn-deep-v2"
    assert home1["deep_has_xg"] is None
    assert home1["deep_players_state"] == "pending"
    assert home1["deep_unused_athlete_ids_json"] is None
    assert json.loads(home1["deep_manifest_json"]) == [
        {"raw_uri": "s3://raw/espn/p1.json.gz"}
    ]
    assert home1["deep_roster_manifest_json"] is None

    away1 = by_key[(700001, 331)]
    assert away1["side"] == "away" and away1["is_home"] is False
    assert away1["cross_pct"] == pytest.approx(0.0)
    assert away1["longball_pct"] == pytest.approx(100.0)
    assert away1["tackle_pct"] == pytest.approx(80.0)
    assert away1["deep_has_xg"] is True
    assert away1["deep_players_state"] == "completed"
    assert json.loads(away1["deep_unused_athlete_ids_json"]) == [228298, 241187]
    assert json.loads(away1["deep_roster_manifest_json"])[0]["team_id"] == 331

    home2 = by_key[(700002, 359)]
    assert home2["deep_has_xg"] is False
    assert home2["deep_players_state"] == "not_applicable"
    assert json.loads(home2["deep_manifest_json"]) == []

    away2 = by_key[(700002, 331)]
    assert away2["has_deep_stats"] is False
    assert away2["deep_parser_version"] is None
    assert away2["deep_has_xg"] is None
    assert away2["deep_players_state"] is None


# --------------------------------------------------------------------------- espn_match_lineups


def test_espn_match_lineups_conform_and_substitution_minute_variants() -> None:
    parents = [_base_match(event_id=700001)]
    lineups = [
        # 1. Non-numeric jersey & formation_place -> NULL typed, raw preserved; starter full match
        _base_lineup(
            athlete_id=1,
            jersey="N/A",
            formation_place="GK",
            starter=True,
            subbed_in=False,
            subbed_out=False,
            sub_in="start",
            sub_out="end",
            lineup_anomaly=None,
            deep_stats_json='{"parser_version":"espn-deep-v2"}',
        ),
        # 2. Subbed in at 45'+2' AND subbed out at 88' via $.plays (with a yellow card at 60' between)
        _base_lineup(
            athlete_id=2,
            jersey=" 14 ",
            formation_place=" 9 ",
            starter=False,
            subbed_in=True,
            subbed_out=True,
            sub_in="47",
            sub_out="88",
            replaced_athlete_id=1,
            substitutions_json=json.dumps(
                {
                    "subbedIn": True,
                    "subbedOut": True,
                    "plays": [
                        {"clock": {"displayValue": "45'+2'"}, "substitution": True},
                        {"clock": {"displayValue": "60'"}, "substitution": False, "yellowCard": True},
                        {"clock": {"displayValue": "88'"}, "substitution": True},
                    ],
                }
            ),
        ),
        # 3. Object-form $.subbedIn / $.subbedOut with didSub = true
        _base_lineup(
            athlete_id=3,
            starter=False,
            subbed_in=True,
            subbed_out=True,
            sub_in="46",
            sub_out="94",
            substitutions_json=json.dumps(
                {
                    "subbedIn": {"didSub": True, "clock": {"displayValue": "45'+1'"}},
                    "subbedOut": {"didSub": True, "clock": {"displayValue": "90'+4'"}},
                }
            ),
        ),
        # 4. Fallback to sub_in / sub_out when substitutions_json is NULL
        _base_lineup(
            athlete_id=4,
            starter=False,
            subbed_in=True,
            subbed_out=True,
            sub_in="63'",
            sub_out="90'+5'",
            substitutions_json=None,
        ),
        # 5. Unused bench player: all sub minutes NULL
        _base_lineup(
            athlete_id=5,
            starter=False,
            subbed_in=False,
            subbed_out=False,
            sub_in=None,
            sub_out=None,
            appearances=0.0,
            substitutions_json='{"subbedIn":false,"subbedOut":false}',
        ),
    ]
    out, _ = _run_sql("espn_match_lineups", matches=parents, lineups=lineups)
    by_ath = {r["athlete_id"]: r for r in out}

    r1 = by_ath[1]
    assert r1["jersey_number"] is None and r1["jersey_raw"] == "N/A"
    assert r1["formation_place"] is None and r1["formation_place_raw"] == "GK"
    assert r1["sub_in_minute"] is None and r1["sub_in_added_minute"] is None
    assert r1["sub_out_minute"] is None and r1["sub_out_added_minute"] is None
    assert r1["lineup_anomaly"] is False
    assert r1["has_deep_stats"] is True

    r2 = by_ath[2]
    assert r2["jersey_number"] == 14 and r2["jersey_raw"] == " 14 "
    assert r2["formation_place"] == 9 and r2["formation_place_raw"] == " 9 "
    assert (r2["sub_in_minute"], r2["sub_in_added_minute"], r2["sub_in_raw"]) == (
        45,
        2,
        "47",
    )
    assert (r2["sub_out_minute"], r2["sub_out_added_minute"], r2["sub_out_raw"]) == (
        88,
        None,
        "88",
    )
    assert r2["has_deep_stats"] is False

    r3 = by_ath[3]
    assert (r3["sub_in_minute"], r3["sub_in_added_minute"]) == (45, 1)
    assert (r3["sub_out_minute"], r3["sub_out_added_minute"]) == (90, 4)

    r4 = by_ath[4]
    assert (r4["sub_in_minute"], r4["sub_in_added_minute"]) == (63, None)
    assert (r4["sub_out_minute"], r4["sub_out_added_minute"]) == (90, 5)

    r5 = by_ath[5]
    assert r5["sub_in_minute"] is None and r5["sub_out_minute"] is None
    assert r5["appearances"] == 0 and isinstance(r5["appearances"], int)


# --------------------------------------------------------------------------- espn_match_events


def test_espn_match_events_clock_and_athlete_ids_parsing() -> None:
    parents = [_base_match(event_id=700001)]
    events = [
        _base_event(
            kind="key_event",
            event_key="p-1",
            clock_value=540.0,
            clock_display="9'",
            athlete_ids="[101]",
            scoring_play=False,
            yellow_card=True,
        ),
        _base_event(
            kind="key_event",
            event_key="p-2",
            clock_value=5580.0,
            clock_display="90'+3'",
            athlete_ids="[101,202,303]",
            scoring_play=True,
            penalty_kick=True,
            home_score=2,
            away_score=1,
        ),
        _base_event(
            kind="commentary",
            event_key="1",
            play_id=None,
            clock_value=None,
            clock_display="",
            team_id=None,
            athlete_ids="[]",
            scoring_play=None,
        ),
        _base_event(
            kind="commentary",
            event_key="2",
            play_id=None,
            clock_value=None,
            clock_display=None,
            team_id=None,
            athlete_ids=None,
        ),
    ]
    out, _ = _run_sql("espn_match_events", matches=parents, events=events)
    by_key = {(r["kind"], r["event_key"]): r for r in out}

    e1 = by_key[("key_event", "p-1")]
    assert e1["clock_seconds"] == pytest.approx(540.0)
    assert (e1["minute"], e1["added_minute"]) == (9, None)
    assert (e1["primary_athlete_id"], e1["secondary_athlete_id"]) == (101, None)
    assert e1["yellow_card"] is True and e1["scoring_play"] is False

    e2 = by_key[("key_event", "p-2")]
    assert (e2["minute"], e2["added_minute"]) == (90, 3)
    assert (e2["primary_athlete_id"], e2["secondary_athlete_id"]) == (101, 202)
    assert e2["athlete_ids_json"] == "[101,202,303]"
    assert e2["penalty_kick"] is True
    assert (e2["home_score"], e2["away_score"]) == (2, 1)

    e3 = by_key[("commentary", "1")]
    assert (e3["minute"], e3["added_minute"]) == (None, None)
    assert (e3["primary_athlete_id"], e3["secondary_athlete_id"]) == (None, None)
    assert e3["athlete_ids_json"] == "[]"

    e4 = by_key[("commentary", "2")]
    assert (e4["minute"], e4["added_minute"]) == (None, None)
    assert (e4["primary_athlete_id"], e4["secondary_athlete_id"]) == (None, None)
    assert e4["athlete_ids_json"] is None
