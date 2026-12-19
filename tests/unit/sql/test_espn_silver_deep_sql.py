"""ESPN Silver Deep Core family (#2705, epic #2702): 3 ``dags/sql/silver/espn_*.sql`` tables.

Production Trino SQL templates (``espn_match_plays``, ``espn_match_team_deep_stats``,
``espn_match_player_deep_stats``) are transpiled by sqlglot to DuckDB and executed over
in-memory ``bronze.espn_*`` tables typed directly from the real PyArrow contracts in
``scrapers/espn/{bronze_schema,deep_schema}.py``.

Covers:
- exact column names, order and Trino types against
  ``configs/medallion/espn_silver/core_schema.yaml`` (columns + raw_json + lineage);
- Silver Charter Layer A (``audit_file`` across all 7 ESPN Silver tables) and Layer B
  (``audit_schema`` over canned Trino DESCRIBE + ``_silver_created_at``);
- ``tests/fixtures/bronze_schemas.json`` parity with all 5 native ESPN PyArrow schemas
  (including ``bronze.espn_plays``);
- golden end-to-end execution over recorded ESPN probes in ``tests/fixtures/espn/probes/``
  (``summary_eng1_2020.json``, ``core_roster_eng1_401879300_384.json``,
  ``core_player_statistics_eng1_401879300_384_241187.json``,
  ``core_player_statistics_eng1_740642_370_228298_unused.json``) parsed through
  ``scrapers.espn.{parsers,bronze_rows,deep_parser}``;
- ``has_xg`` mask semantics across plays, team EAV and player EAV (``NULL`` on
  ``xg``/``xgot``/``expected*`` when ``has_xg != True``, real ``0.0`` preserved when
  ``has_xg = True``);
- ``participants_json`` ``$ref`` / ``id`` extraction, ``clock_display`` -> ``minute`` /
  ``added_minute``, 5 ``flags_json`` booleans and 6 coordinates on ``espn_match_plays``;
- Stage 1 (``espn_match.deep_state = 'completed'``) and Stage 2 (both deduplicated
  ``espn_team_stats`` envelopes have ``$.players_state = 'completed'``) fencing;
- canonical parent deduplication strictly before ``CROSS JOIN UNNEST`` (zero batch mixing),
  lineage overrides (``_parser_version``, ``_raw_uri``) and partition-local pushdown.
"""

from __future__ import annotations

import copy
import importlib.util
import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import yaml

from scrapers.espn import bronze_schema, deep_parser, deep_schema
from scrapers.espn.bronze_rows import (
    BatchStamp,
    RawRef,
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
from scrapers.espn.parser_common import canonical_json
from scrapers.espn.parsers import parse_scoreboards, parse_summary

pytestmark = pytest.mark.unit

sqlglot = pytest.importorskip("sqlglot")
duckdb = pytest.importorskip("duckdb")

ROOT = Path(__file__).resolve().parents[3]
SILVER_SQL_DIR = ROOT / "dags" / "sql" / "silver"
SCHEMA_PATH = ROOT / "configs" / "medallion" / "espn_silver" / "core_schema.yaml"
AUDIT_SCRIPT_PATH = ROOT / "scripts" / "audit_silver_charter.py"
PROBES_DIR = ROOT / "tests" / "fixtures" / "espn" / "probes"
BRONZE_SNAPSHOT_PATH = ROOT / "tests" / "fixtures" / "bronze_schemas.json"

DEEP_TABLES = (
    "espn_match_plays",
    "espn_match_team_deep_stats",
    "espn_match_player_deep_stats",
)

ALL_ESPN_SILVER_TABLES = (
    "espn_matches",
    "espn_match_teams",
    "espn_match_lineups",
    "espn_match_events",
    "espn_match_plays",
    "espn_match_team_deep_stats",
    "espn_match_player_deep_stats",
)

EXPECTED_COLUMN_COUNTS = {
    "espn_match_plays": 36,
    "espn_match_team_deep_stats": 16,
    "espn_match_player_deep_stats": 17,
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
    "s3://raw/espn/blobs/sha256/cd/cd.json.gz",
    "cd" * 32,
    datetime(2026, 10, 31, 10, 0, 0, tzinfo=timezone.utc),
)
DEFAULT_STAMP = BatchStamp("batch-deep-001", datetime(2026, 10, 31, 11, 0, 0))


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        "audit_silver_charter_2705_espn_deep", AUDIT_SCRIPT_PATH
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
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


NATIVE_BRONZE_SCHEMAS: dict[str, pa.Schema] = {
    **bronze_schema.TABLES,
    deep_schema.PLAYS_TABLE: deep_schema.PLAYS_SCHEMA,
}

BRONZE_TABLE_DDL: dict[str, list[tuple[str, str]]] = {
    name: [(field.name, _arrow_to_duckdb_type(field.type)) for field in schema]
    for name, schema in NATIVE_BRONZE_SCHEMAS.items()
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
    plays: list[dict[str, Any]] = (),
    where_clause: str | None = None,
) -> tuple[list[dict[str, Any]], list[tuple[str, str]]]:
    """Create typed bronze tables in DuckDB and run the transpiled Silver SELECT."""
    rows_by_bronze = {
        "espn_match": list(matches),
        "espn_team_stats": list(team_stats),
        "espn_match_lineup": list(lineups),
        "espn_match_events": list(events),
        "espn_plays": list(plays),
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


def _base_match(**overrides: Any) -> dict[str, Any]:
    row = {col: None for col, _ in BRONZE_TABLE_DDL["espn_match"]}
    row.update(
        {
            "competition_slug": "eng.1",
            "season_year": 2026,
            "event_id": 401879300,
            "kickoff": datetime(2026, 9, 20, 14, 0, 0),
            "kickoff_confirmed": True,
            "status": "STATUS_FULL_TIME",
            "status_map_version": "espn-status-v1",
            "terminal": True,
            "played_final": True,
            "terminal_nonplayed": False,
            "home_team_id": 384,
            "home_team": "Crystal Palace",
            "away_team_id": 359,
            "away_team": "Arsenal",
            "home_score": 0,
            "away_score": 2,
            "season_start_date": date(2026, 8, 1),
            "season_end_date": date(2027, 5, 30),
            "disposition": "captured",
            "anomalies": "[]",
            "lineup_state": "captured",
            "team_stats_state": "captured",
            "events_state": "captured",
            "deep_state": "completed",
            "parse_state": "ok",
            "_source": "espn",
            "_ingested_at": datetime(2026, 10, 31, 11, 0, 0),
            "_batch_id": "b-deep-100",
            "_source_fetched_at": datetime(2026, 10, 31, 10, 0, 0),
            "raw_uri": "s3://raw/espn/summary_401879300.json.gz",
            "raw_sha256": "aa" * 32,
            "parser_version": "espn-summary-v1",
        }
    )
    row.update(overrides)
    return row


def _base_team_stats(**overrides: Any) -> dict[str, Any]:
    row = {col: None for col, _ in BRONZE_TABLE_DDL["espn_team_stats"]}
    for stat in bronze_schema.TEAM_STAT_COLUMNS:
        row[stat] = 5.0
    row.update(
        {
            "competition_slug": "eng.1",
            "season_year": 2026,
            "event_id": 401879300,
            "team_id": 384,
            "team": "Crystal Palace",
            "home_away": "home",
            "formation": "3-4-2-1",
            "team_stats_state": "captured",
            "deep_stats_json": None,
            "_source": "espn",
            "_ingested_at": datetime(2026, 10, 31, 11, 0, 0),
            "_batch_id": "b-deep-100",
            "_source_fetched_at": datetime(2026, 10, 31, 10, 0, 0),
            "raw_uri": "s3://raw/espn/summary_401879300.json.gz",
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
            "season_year": 2026,
            "event_id": 401879300,
            "team_id": 384,
            "team": "Crystal Palace",
            "home_away": "home",
            "athlete_id": 241187,
            "player": "Jean-Philippe Mateta",
            "jersey": "14",
            "position": "Forward",
            "formation_place": "9",
            "starter": True,
            "subbed_in": False,
            "subbed_out": True,
            "sub_in": "start",
            "sub_out": "63'",
            "appearances": 1.0,
            "substitutions_json": '{"subbedIn":false,"subbedOut":true}',
            "lineup_anomaly": False,
            "deep_stats_json": None,
            "_source": "espn",
            "_ingested_at": datetime(2026, 10, 31, 11, 0, 0),
            "_batch_id": "b-deep-100",
            "_source_fetched_at": datetime(2026, 10, 31, 10, 0, 0),
            "raw_uri": "s3://raw/espn/summary_401879300.json.gz",
            "raw_sha256": "aa" * 32,
            "parser_version": "espn-summary-v1",
        }
    )
    row.update(overrides)
    return row


def _base_play(**overrides: Any) -> dict[str, Any]:
    row = {col: None for col, _ in BRONZE_TABLE_DDL["espn_plays"]}
    row.update(
        {
            "competition_slug": "eng.1",
            "season_year": 2026,
            "event_id": 401879300,
            "play_id": "1001",
            "type_id": "70",
            "type_text": "Goal",
            "text": "Goal!",
            "period": 1,
            "clock_value": 1500.0,
            "clock_display": "25'",
            "team_id": 384,
            "participants_json": "[]",
            "x": 88.5,
            "y": 50.0,
            "x2": 100.0,
            "y2": 51.2,
            "goal_y": 48.8,
            "goal_z": 12.5,
            "xg": 0.35,
            "xgot": 0.62,
            "flags_json": canonical_json(
                {
                    "scoringPlay": True,
                    "redCard": False,
                    "yellowCard": False,
                    "penaltyKick": False,
                    "ownGoal": False,
                }
            ),
            "_source": "espn",
            "_ingested_at": datetime(2026, 10, 31, 11, 0, 0),
            "_batch_id": "b-deep-100",
            "_source_fetched_at": datetime(2026, 10, 31, 10, 0, 0),
            "raw_uri": "s3://raw/espn/plays_401879300_p1.json.gz",
            "raw_sha256": "bb" * 32,
            "parser_version": deep_parser.PARSER_VERSION,
        }
    )
    row.update(overrides)
    return row


def _team_deep_envelope(
    stats_body: dict[str, Any],
    *,
    has_xg: bool | None,
    players_state: str = "completed",
    parser_version: str | None = deep_parser.PARSER_VERSION,
) -> str:
    validated = deep_parser.statistics(stats_body)
    envelope: dict[str, Any] = {
        "has_xg": has_xg,
        "statistics": deep_parser.mask_xg(validated, has_xg),
        "manifest": [{"page": 1, "raw_uri": "s3://raw/espn/plays_p1.json.gz"}],
        "players_state": players_state,
    }
    if parser_version is not None:
        envelope["parser_version"] = parser_version
    return canonical_json(envelope)


def _player_deep_envelope(
    stats_body: dict[str, Any],
    *,
    athlete_id: int,
    has_xg: bool | None,
    player_raw_uri: str | None = "s3://raw/espn/player_stats_241187.json.gz",
    parser_version: str | None = deep_parser.PARSER_VERSION,
) -> str:
    body = copy.deepcopy(stats_body)
    body["athlete"] = {
        "$ref": (
            "http://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/"
            f"seasons/2026/athletes/{athlete_id}?lang=en&region=us"
        )
    }
    validated = deep_parser.player_statistics(body, athlete_id)
    manifest: dict[str, Any] = {"athlete_id": athlete_id}
    if player_raw_uri is not None:
        manifest["raw_uri"] = player_raw_uri
    envelope: dict[str, Any] = {
        "has_xg": has_xg,
        "statistics": deep_parser.mask_xg(validated, has_xg),
        "manifest": manifest,
    }
    if parser_version is not None:
        envelope["parser_version"] = parser_version
    return canonical_json(envelope)


def _enrich_team_catalog_to_146(base_probe: dict[str, Any]) -> dict[str, Any]:
    """Extend the 117-metric recorded Core statistics probe with 29 team-level Core stats (#1513)."""
    body = copy.deepcopy(base_probe)
    extra_by_cat = {
        "defensive": [
            ("interceptions", "INT", 9.0, "9"),
            ("outfielderBlock", "BLK", 3.0, "3"),
            ("possWonDef3rd", "PWDT", 18.0, "18"),
            ("clearanceOffLine", "COL", 0.0, "0"),
            ("lastManTackle", "LMT", 0.0, "0"),
        ],
        "general": [
            ("possessionPct", "POSS%", 54.2, "54.2"),
            ("totalContest", "CONT", 22.0, "22"),
            ("wonContest", "WCONT", 11.0, "11"),
            ("dispossessed", "DISP", 8.0, "8"),
            ("secondYellow", "2YC", 0.0, "0"),
            ("rescindedRedCard", "RRC", 0.0, "0"),
            ("accurateBackZonePass", "ABZP", 195.0, "195"),
            ("totalBackZonePass", "TBZP", 215.0, "215"),
        ],
        "goalKeeping": [
            ("savePct", "SV%", 0.75, "0.8"),
            ("bigChanceSaves", "BCS", 1.0, "1"),
            ("crossesCaught", "CC", 2.0, "2"),
            ("goodHighClaim", "GHC", 1.0, "1"),
            ("penaltyKicksSaved", "PKS", 0.0, "0"),
            ("accurateKeeperSweeper", "AKS", 1.0, "1"),
            ("totalKeeperSweeper", "TKS", 1.0, "1"),
            ("unclaimedCrosses", "UCC", 0.0, "0"),
        ],
        "offensive": [
            ("bigChanceCreated", "BCC", 3.0, "3"),
            ("finalThirdEntries", "FTE", 48.0, "48"),
            ("penAreaEntries", "PAE", 24.0, "24"),
            ("hitWoodwork", "WOOD", 1.0, "1"),
            ("totalFwdZonePass", "TFZP", 210.0, "210"),
            ("expectedGoalsOnTarget", "xGOT", 1.54, "1.54"),
            ("expectedAssistsSetPlay", "xASP", 0.0, "0.00"),
            ("expectedGoalsSetPlay", "xGSP", 0.0, "0.00"),
        ],
    }
    for cat in body["splits"]["categories"]:
        for name, abbr, val, disp in extra_by_cat.get(cat["name"], ()):
            cat["stats"].append(
                {
                    "name": name,
                    "displayName": name,
                    "shortDisplayName": abbr,
                    "description": name,
                    "abbreviation": abbr,
                    "value": val,
                    "displayValue": disp,
                }
            )
    return body


# --------------------------------------------------------------------------- schema & charter


@pytest.mark.parametrize("table", DEEP_TABLES)
def test_schema_matches_core_schema_yaml_columns_order_and_types(table: str) -> None:
    _, trino_cols = _run_sql(table)
    spec = CORE_SCHEMA["tables"][table]
    expected = [(c["name"], c["type"].lower()) for c in spec["columns"]]
    expected += [(r["name"], r.get("type", "VARCHAR").lower()) for r in spec["raw_json"]]
    expected += [(c["name"], c["type"].lower()) for c in CORE_SCHEMA["lineage_columns"]]

    assert len(expected) == EXPECTED_COLUMN_COUNTS[table]
    assert [name for name, _ in trino_cols] == [name for name, _ in expected]
    assert trino_cols == expected


@pytest.mark.parametrize("table", DEEP_TABLES)
def test_charter_layer_a_and_layer_b_compliant(table: str) -> None:
    assert AUDIT.audit_file(_sql_path(table)) == []
    _, trino_cols = _run_sql(table)
    cursor = _FakeCursor(trino_cols + [("_silver_created_at", "timestamp(6)")])
    assert AUDIT.audit_schema(cursor, table) == []


def test_all_7_espn_silver_tables_present_and_charter_compliant() -> None:
    espn_files = AUDIT.filter_sql_files(AUDIT.silver_sql_files(), source="espn")
    stems = [f.stem for f in espn_files]
    assert set(stems) == set(ALL_ESPN_SILVER_TABLES)
    assert len(espn_files) == 7
    cores = AUDIT.load_core_schemas()
    for path in espn_files:
        assert AUDIT.audit_file(path, cores) == [], path.name


def test_bronze_schema_snapshot_matches_all_5_native_arrow_contracts() -> None:
    snapshot_tables = json.loads(BRONZE_SNAPSHOT_PATH.read_text(encoding="utf-8"))[
        "tables"
    ]
    for bname, col_defs in BRONZE_TABLE_DDL.items():
        expected = {
            col: DUCKDB_TRINO_TYPES[dtype] for col, dtype in sorted(col_defs)
        }
        assert snapshot_tables[f"bronze.{bname}"]["columns"] == expected


# --------------------------------------------------------------------------- golden recorded probes


def test_recorded_deep_core_probes_end_to_end_and_has_xg_mask() -> None:
    # 1. Load real recorded Core probes from tests/fixtures/espn/probes/
    roster_probe = json.loads(
        (PROBES_DIR / "core_roster_eng1_401879300_384.json").read_text(encoding="utf-8")
    )
    stats_117_xg = json.loads(
        (
            PROBES_DIR / "core_player_statistics_eng1_401879300_384_241187.json"
        ).read_text(encoding="utf-8")
    )
    stats_94_no_xg = json.loads(
        (
            PROBES_DIR / "core_player_statistics_eng1_740642_370_228298_unused.json"
        ).read_text(encoding="utf-8")
    )
    # Also verify Summary -> Bronze -> Deep compatibility using recorded summary_eng1_2020.json
    summary_bytes = (PROBES_DIR / "summary_eng1_2020.json").read_bytes()
    summary_payload = json.loads(summary_bytes)
    header = summary_payload["header"]
    comp_raw = header["competitions"][0]
    edition = Edition(
        2020,
        "eng.1 2020",
        date(2020, 9, 12),
        date(2021, 5, 23),
        True,
        EntityCapabilities(
            CapabilityState.PROVEN, CapabilityState.UNKNOWN, CapabilityState.UNKNOWN
        ),
        (),
    )
    competition = Competition(
        int(header["league"]["id"]),
        "eng.1",
        "Premier League",
        Gender.MALE,
        AgeClass.SENIOR,
        True,
        (edition,),
        ("detail.gender=MALE",),
        ("manual: senior",),
        LegacyAliases("ENG-Premier League", (), {2020: ("2020",)}),
    )
    scoreboard = {
        "leagues": [{"id": header["league"]["id"], "slug": "eng.1"}],
        "events": [
            {
                "id": header["id"],
                "date": comp_raw["date"],
                "season": {"year": 2020},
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
    (sched_ev,) = parse_scoreboards(
        [json.dumps(scoreboard, separators=(",", ":")).encode()],
        competition=competition,
        edition=edition,
        query_start=date(2020, 1, 1),
        query_end=date(2021, 12, 31),
    )
    parsed_sum = parse_summary(
        summary_bytes, competition=competition, edition=edition, event=sched_ev
    )
    m_2020 = match_row(sched_ev, parsed_sum, raw=DEFAULT_RAW, stamp=DEFAULT_STAMP)
    m_2020["deep_state"] = "completed"
    t_2020 = team_stats_rows(sched_ev, parsed_sum, raw=DEFAULT_RAW, stamp=DEFAULT_STAMP)
    l_2020 = lineup_rows(sched_ev, parsed_sum, raw=DEFAULT_RAW, stamp=DEFAULT_STAMP)

    # Recorded roster probe: 11 starters + 5 subbed-in = 16 played, 4 unused bench athletes
    parsed_roster = deep_parser.parse_roster(roster_probe)
    played_ids = sorted(aid for aid, played in parsed_roster.items() if played)
    unused_ids = sorted(aid for aid, played in parsed_roster.items() if not played)
    assert len(played_ids) == 16 and len(unused_ids) == 4
    assert 241187 in played_ids and 168421 in unused_ids

    # Confirm xg_support over recorded Core statistics probes (True / False / None)
    assert deep_parser.xg_support([stats_117_xg]) is True
    assert deep_parser.xg_support([stats_94_no_xg]) is False
    all_zero_xg_probe = copy.deepcopy(stats_117_xg)
    for cat in all_zero_xg_probe["splits"]["categories"]:
        for st in cat["stats"]:
            if deep_parser._xg_key(st["name"]):
                st["value"] = 0.0
                st["displayValue"] = "0.00"
    assert deep_parser.xg_support([all_zero_xg_probe]) is None

    # Build 146-metric team body (with both positive xG and real 0.0 expectedAssistsSetPlay)
    team_146 = _enrich_team_catalog_to_146(stats_117_xg)
    total_team_metrics = sum(
        len(cat["stats"]) for cat in team_146["splits"]["categories"]
    )
    assert total_team_metrics == 146

    # Match 401879300 (eng.1 2026): has_xg = True (real 0.0 preserved alongside positive xG)
    m_xg_true = _base_match(event_id=401879300, deep_state="completed")
    teams_xg_true = [
        _base_team_stats(
            event_id=401879300,
            team_id=384,
            home_away="home",
            deep_stats_json=_team_deep_envelope(
                team_146, has_xg=True, players_state="completed"
            ),
        ),
        _base_team_stats(
            event_id=401879300,
            team_id=359,
            home_away="away",
            deep_stats_json=_team_deep_envelope(
                team_146, has_xg=True, players_state="completed"
            ),
        ),
    ]
    # Include a real 0.0 expectedAssistsSetPlay on player 241187 alongside positive expectedGoals
    player_241187_body = copy.deepcopy(stats_117_xg)
    for cat in player_241187_body["splits"]["categories"]:
        if cat["name"] == "offensive":
            cat["stats"].append(
                {
                    "name": "expectedAssistsSetPlay",
                    "abbreviation": "xASP",
                    "value": 0.0,
                    "displayValue": "0.00",
                }
            )
    lineups_xg_true = [
        _base_lineup(
            event_id=401879300,
            team_id=384,
            home_away="home",
            athlete_id=241187,
            deep_stats_json=_player_deep_envelope(
                player_241187_body,
                athlete_id=241187,
                has_xg=True,
                player_raw_uri="s3://raw/espn/p_401879300_384_241187.json.gz",
            ),
        ),
        # Sparse 94-metric probe under has_xg=True keeps real 0.0 values
        _base_lineup(
            event_id=401879300,
            team_id=359,
            home_away="away",
            athlete_id=297370,
            deep_stats_json=_player_deep_envelope(
                stats_94_no_xg,
                athlete_id=297370,
                has_xg=True,
                player_raw_uri="s3://raw/espn/p_401879300_359_297370.json.gz",
            ),
        ),
        # Unused substitute from core_roster probe -> deep_stats_json is NULL -> omitted in EAV
        _base_lineup(
            event_id=401879300,
            team_id=384,
            home_away="home",
            athlete_id=168421,
            starter=False,
            appearances=0.0,
            deep_stats_json=None,
        ),
    ]

    raw_plays_xg_true = [
        {
            "id": "401879300001",
            "type": {"id": "70", "text": "Goal"},
            "text": "Goal! Jean-Philippe Mateta assisted by Tyrick Mitchell.",
            "period": {"number": 1},
            "clock": {"value": 2820.0, "displayValue": "45'+2'"},
            "team": {
                "$ref": "http://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2026/teams/384?lang=en&region=us"
            },
            "participants": [
                {
                    "athlete": roster_probe["entries"][8]["athlete"],  # 241187 via $ref
                    "type": "shooter",
                },
                {
                    "athlete": roster_probe["entries"][6]["athlete"],  # 300853 via $ref
                    "type": "assister",
                },
            ],
            "fieldPositionX": 89.4,
            "fieldPositionY": 51.0,
            "endFieldPositionX": 100.0,
            "endFieldPositionY": 49.2,
            "goalPositionY": 49.2,
            "goalPositionZ": 15.0,
            "expectedGoals": 0.42,
            "expectedGoalsOnTarget": 0.78,
            "scoringPlay": True,
            "redCard": False,
            "yellowCard": False,
            "penaltyKick": False,
            "ownGoal": False,
        },
        {
            "id": "401879300002",
            "type": {"id": "13", "text": "Pass"},
            "text": "Pass with real 0.0 xG/xGOT in xG-supported match.",
            "period": {"number": 2},
            "clock": {"value": 3600.0, "displayValue": "60'"},
            "team": {"id": "384"},
            "participants": [
                {"athlete": roster_probe["entries"][0]["athlete"], "type": "passer"}
            ],
            "fieldPositionX": 35.0,
            "fieldPositionY": 40.0,
            "endFieldPositionX": 52.0,
            "endFieldPositionY": 62.0,
            "expectedGoals": 0.0,
            "expectedGoalsOnTarget": 0.0,
            "scoringPlay": False,
        },
    ]
    plays_xg_true = [
        _base_play(
            event_id=401879300,
            **deep_parser.play_values(p, has_xg=True),
        )
        for p in raw_plays_xg_true
    ]

    # Match 578281 (recorded summary_eng1_2020.json): has_xg = None / False -> expected* masked to NULL
    for t_row in t_2020:
        t_row["deep_stats_json"] = _team_deep_envelope(
            team_146,
            has_xg=False if t_row["home_away"] == "home" else None,
            players_state="completed",
        )
    played_2020 = l_2020[0]
    played_2020["deep_stats_json"] = _player_deep_envelope(
        stats_117_xg,
        athlete_id=int(played_2020["athlete_id"]),
        has_xg=None,
        player_raw_uri="s3://raw/espn/p_578281_no_xg.json.gz",
    )
    plays_no_xg = [
        _base_play(
            competition_slug="eng.1",
            season_year=2020,
            event_id=578281,
            **deep_parser.play_values(
                {
                    "id": "578281001",
                    "type": {"id": "68", "text": "Shot"},
                    "text": "Placeholder 0.0 xG in unconfirmed match.",
                    "period": {"number": 2},
                    "clock": {"value": 5580.0, "displayValue": "90'+3'"},
                    "team": {"id": str(t_2020[0]["team_id"])},
                    "participants": [
                        {
                            "athlete": {
                                "$ref": (
                                    "http://sports.core.api.espn.com/v2/sports/soccer/"
                                    f"leagues/eng.1/seasons/2020/athletes/{played_2020['athlete_id']}"
                                )
                            },
                            "type": "shooter",
                        }
                    ],
                    "expectedGoals": 0.0,
                    "expectedGoalsOnTarget": 0.0,
                    "scoringPlay": False,
                },
                has_xg=None,
            ),
        )
    ]

    all_matches = [m_xg_true, m_2020]
    all_teams = [*teams_xg_true, *t_2020]
    all_lineups = [*lineups_xg_true, *l_2020]
    all_plays = [*plays_xg_true, *plays_no_xg]

    out_plays, _ = _run_sql("espn_match_plays", matches=all_matches, plays=all_plays)
    out_team_deep, _ = _run_sql(
        "espn_match_team_deep_stats", matches=all_matches, team_stats=all_teams
    )
    out_player_deep, _ = _run_sql(
        "espn_match_player_deep_stats",
        matches=all_matches,
        team_stats=all_teams,
        lineups=all_lineups,
    )

    # --- Plays assertions ---
    assert len(out_plays) == 3
    plays_by_id = {r["play_id"]: r for r in out_plays}

    p_goal = plays_by_id["401879300001"]
    assert (p_goal["minute"], p_goal["added_minute"]) == (45, 2)
    assert p_goal["clock_seconds"] == pytest.approx(2820.0)
    assert (p_goal["primary_athlete_id"], p_goal["primary_participant_type"]) == (
        241187,
        "shooter",
    )
    assert (p_goal["secondary_athlete_id"], p_goal["secondary_participant_type"]) == (
        300853,
        "assister",
    )
    assert p_goal["scoring_play"] is True and p_goal["yellow_card"] is False
    assert p_goal["xg"] == pytest.approx(0.42)
    assert p_goal["xgot"] == pytest.approx(0.78)
    assert "$ref" in p_goal["participants_json"]

    p_real_zero = plays_by_id["401879300002"]
    assert (p_real_zero["minute"], p_real_zero["added_minute"]) == (60, None)
    assert p_real_zero["primary_athlete_id"] == 234172
    assert p_real_zero["secondary_athlete_id"] is None
    assert p_real_zero["xg"] == 0.0 and p_real_zero["xg"] is not None
    assert p_real_zero["xgot"] == 0.0 and p_real_zero["xgot"] is not None

    p_masked = plays_by_id["578281001"]
    assert (p_masked["minute"], p_masked["added_minute"]) == (90, 3)
    assert p_masked["primary_athlete_id"] == int(played_2020["athlete_id"])
    assert p_masked["xg"] is None and p_masked["xgot"] is None

    # --- Team deep EAV assertions ---
    # 4 sides across 2 matches x 146 metrics = 584 unique EAV rows
    assert len(out_team_deep) == 4 * 146
    team_nks = {
        (
            r["competition_slug"],
            r["season_year"],
            r["event_id"],
            r["team_id"],
            r["stat_category"],
            r["stat_name"],
        )
        for r in out_team_deep
    }
    assert len(team_nks) == len(out_team_deep)
    assert {r["stat_category"] for r in out_team_deep} == {
        "defensive",
        "general",
        "goalKeeping",
        "offensive",
    }
    assert all(r["_parser_version"] == "espn-deep-v2" for r in out_team_deep)

    t_xg_map = {
        (r["stat_category"], r["stat_name"]): r
        for r in out_team_deep
        if r["event_id"] == 401879300 and r["team_id"] == 384
    }
    assert t_xg_map[("offensive", "expectedGoals")]["has_xg"] is True
    assert t_xg_map[("offensive", "expectedGoals")]["stat_value"] == pytest.approx(0.769)
    assert t_xg_map[("goalKeeping", "expectedGoalsConceded")]["stat_value"] == pytest.approx(
        1.015
    )
    assert t_xg_map[("offensive", "bigChanceCreated")]["stat_value"] == pytest.approx(3.0)
    assert t_xg_map[("offensive", "finalThirdEntries")]["stat_value"] == pytest.approx(48.0)
    # Real 0.0 on expected* is preserved when has_xg = True
    assert t_xg_map[("offensive", "expectedAssistsSetPlay")]["stat_value"] == 0.0
    assert t_xg_map[("offensive", "expectedAssistsSetPlay")]["stat_display_value"] == "0.00"

    # When has_xg = False (home) or None (away) on match 578281, all expected* are NULL, non-xG zeros stay 0.0
    for side_row in t_2020:
        side_map = {
            (r["stat_category"], r["stat_name"]): r
            for r in out_team_deep
            if r["event_id"] == 578281 and r["team_id"] == side_row["team_id"]
        }
        expected_flag = False if side_row["home_away"] == "home" else None
        assert side_map[("offensive", "expectedGoals")]["has_xg"] is expected_flag
        for (cat, sname), srow in side_map.items():
            if sname.startswith("expected"):
                assert srow["stat_value"] is None, (cat, sname)
                assert srow["stat_display_value"] is None, (cat, sname)
        assert side_map[("general", "redCards")]["stat_value"] == 0.0

    # --- Player deep EAV assertions ---
    # Match 401879300: player 241187 (117 + 1 = 118 stats) + player 297370 (94 stats); unused 168421 = 0
    # Match 578281: 1 played athlete (117 stats), remaining 35 lineup rows have NULL deep_stats_json
    assert len(out_player_deep) == 118 + 94 + 117
    player_nks = {
        (
            r["competition_slug"],
            r["season_year"],
            r["event_id"],
            r["team_id"],
            r["athlete_id"],
            r["stat_category"],
            r["stat_name"],
        )
        for r in out_player_deep
    }
    assert len(player_nks) == len(out_player_deep)
    assert 168421 not in {r["athlete_id"] for r in out_player_deep}

    p241187 = {
        (r["stat_category"], r["stat_name"]): r
        for r in out_player_deep
        if r["event_id"] == 401879300 and r["athlete_id"] == 241187
    }
    assert len(p241187) == 118
    assert p241187[("offensive", "expectedGoals")]["stat_value"] == pytest.approx(0.769)
    assert p241187[("offensive", "expectedAssistsSetPlay")]["stat_value"] == 0.0
    assert p241187[("offensive", "expectedAssistsSetPlay")]["stat_display_value"] == "0.00"
    assert (
        p241187[("general", "minutes")]["_raw_uri"]
        == "s3://raw/espn/p_401879300_384_241187.json.gz"
    )
    assert p241187[("general", "minutes")]["_parser_version"] == "espn-deep-v2"

    p_no_xg = {
        (r["stat_category"], r["stat_name"]): r
        for r in out_player_deep
        if r["event_id"] == 578281
    }
    assert len(p_no_xg) == 117
    assert p_no_xg[("offensive", "expectedGoals")]["has_xg"] is None
    assert p_no_xg[("offensive", "expectedGoals")]["stat_value"] is None
    assert p_no_xg[("offensive", "expectedGoals")]["stat_display_value"] is None
    assert p_no_xg[("offensive", "expectedAssists")]["stat_value"] is None
    assert p_no_xg[("goalKeeping", "expectedGoalsConceded")]["stat_value"] is None
    assert p_no_xg[("general", "redCards")]["stat_value"] == 0.0


# --------------------------------------------------------------------------- espn_match_plays edge cases


def test_espn_match_plays_participants_ref_id_clock_flags_and_coordinates() -> None:
    parents = [_base_match(event_id=401879300, deep_state="completed")]
    three_participants = canonical_json(
        [
            {
                "athlete": {
                    "$ref": "http://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2026/athletes/111111?lang=en&region=us"
                },
                "type": "scorer",
            },
            {
                "athlete": {"id": "222222"},
                "type": "assister",
            },
            {
                "athlete": {
                    "$ref": "http://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2026/athletes/333333"
                },
                "type": "second_assister",
            },
        ]
    )
    plays = [
        # 1. 3 participants ($ref with query + direct id + 3rd preserved in participants_json), all 5 flags
        _base_play(
            play_id="p-1",
            clock_value=5580.0,
            clock_display="90'+3'",
            participants_json=three_participants,
            flags_json=canonical_json(
                {
                    "scoringPlay": True,
                    "redCard": False,
                    "yellowCard": False,
                    "penaltyKick": True,
                    "ownGoal": False,
                }
            ),
            x=88.0,
            y=50.0,
            x2=100.0,
            y2=50.0,
            goal_y=50.5,
            goal_z=10.2,
        ),
        # 2. Empty id "" falls back to $ref; 1 participant -> secondary_* is NULL; red + ownGoal + NULL flag
        _base_play(
            play_id="p-2",
            clock_value=2700.0,
            clock_display="45'",
            participants_json=canonical_json(
                [
                    {
                        "athlete": {
                            "id": "",
                            "$ref": "http://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/athletes/444444#anchor",
                        },
                        "type": "foul_committed",
                    }
                ]
            ),
            flags_json=canonical_json(
                {
                    "scoringPlay": False,
                    "redCard": True,
                    "yellowCard": True,
                    "penaltyKick": None,
                    "ownGoal": True,
                }
            ),
            x=None,
            y=None,
            x2=None,
            y2=None,
            goal_y=None,
            goal_z=None,
            xg=None,
            xgot=None,
        ),
        # 3. Malformed $ref and empty clock_display -> TRY_CAST yields NULL without error, raw preserved
        _base_play(
            play_id="p-3",
            clock_value=None,
            clock_display="",
            team_id=None,
            participants_json='[{"athlete":{"$ref":"http://sports.core.api.espn.com/v2/athletes/not_numeric"},"type":"unknown"}]',
            flags_json="{}",
        ),
    ]
    out, _ = _run_sql("espn_match_plays", matches=parents, plays=plays)
    by_id = {r["play_id"]: r for r in out}

    r1 = by_id["p-1"]
    assert (r1["minute"], r1["added_minute"]) == (90, 3)
    assert (r1["primary_athlete_id"], r1["primary_participant_type"]) == (111111, "scorer")
    assert (r1["secondary_athlete_id"], r1["secondary_participant_type"]) == (
        222222,
        "assister",
    )
    assert len(json.loads(r1["participants_json"])) == 3
    assert (
        r1["scoring_play"],
        r1["red_card"],
        r1["yellow_card"],
        r1["penalty_kick"],
        r1["own_goal"],
    ) == (True, False, False, True, False)
    assert (r1["x"], r1["y"], r1["x2"], r1["y2"], r1["goal_y"], r1["goal_z"]) == (
        88.0,
        50.0,
        100.0,
        50.0,
        50.5,
        10.2,
    )

    r2 = by_id["p-2"]
    assert (r2["minute"], r2["added_minute"]) == (45, None)
    assert (r2["primary_athlete_id"], r2["primary_participant_type"]) == (
        444444,
        "foul_committed",
    )
    assert r2["secondary_athlete_id"] is None and r2["secondary_participant_type"] is None
    assert (
        r2["scoring_play"],
        r2["red_card"],
        r2["yellow_card"],
        r2["penalty_kick"],
        r2["own_goal"],
    ) == (False, True, True, None, True)

    r3 = by_id["p-3"]
    assert (r3["minute"], r3["added_minute"]) == (None, None)
    assert r3["primary_athlete_id"] is None and r3["primary_participant_type"] == "unknown"
    assert "not_numeric" in r3["participants_json"]


# --------------------------------------------------------------------------- fencing & pre-UNNEST dedup


def test_deep_state_and_stage2_players_state_fencing() -> None:
    t1 = datetime(2026, 10, 31, 10, 0, 0)
    t2 = datetime(2026, 10, 31, 11, 0, 0)

    small_body = {
        "splits": {
            "categories": [
                {
                    "name": "general",
                    "stats": [
                        {
                            "name": "minutes",
                            "abbreviation": "MIN",
                            "value": 90.0,
                            "displayValue": "90",
                        }
                    ],
                }
            ]
        }
    }
    env_pending = _team_deep_envelope(small_body, has_xg=True, players_state="pending")
    env_completed = _team_deep_envelope(small_body, has_xg=True, players_state="completed")
    env_na = _team_deep_envelope(small_body, has_xg=True, players_state="not_applicable")
    p_env_1 = _player_deep_envelope(small_body, athlete_id=101, has_xg=True)

    matches = [
        # Event 1: Stage 1 -> Stage 2 completed (with duplicate match row in Bronze -> 0 fan-out)
        _base_match(event_id=1, deep_state="pending", _ingested_at=t1, _batch_id="b-1"),
        _base_match(event_id=1, deep_state="completed", _ingested_at=t2, _batch_id="b-2"),
        # Event 2: Stage 1 completed, Stage 2 partial (home completed, away still pending)
        _base_match(event_id=2, deep_state="completed", _ingested_at=t2),
        # Event 3: Stage 1 completed, Stage 2 has only 1 team row in espn_team_stats
        _base_match(event_id=3, deep_state="completed", _ingested_at=t2),
        # Event 4: Stage 1 pending -> fenced out of ALL 3 Deep Core tables
        _base_match(event_id=4, deep_state="pending", _ingested_at=t2),
        # Event 5: Older batch was completed, newer batch reset to pending -> fenced out!
        _base_match(event_id=5, deep_state="completed", _ingested_at=t1, _batch_id="b-1"),
        _base_match(event_id=5, deep_state="pending", _ingested_at=t2, _batch_id="b-2"),
        # Event 6: Stage 1 completed, Stage 2 not_applicable -> team deep in, player deep out
        _base_match(event_id=6, deep_state="completed", _ingested_at=t2),
    ]

    team_stats = [
        # Event 1: Stage 1 pending at t1, Stage 2 completed at t2 for both teams
        _base_team_stats(
            event_id=1, team_id=384, _ingested_at=t1, deep_stats_json=env_pending
        ),
        _base_team_stats(
            event_id=1, team_id=384, _ingested_at=t2, deep_stats_json=env_completed
        ),
        _base_team_stats(
            event_id=1,
            team_id=359,
            home_away="away",
            _ingested_at=t2,
            deep_stats_json=env_completed,
        ),
        # Event 2: home completed, away pending (plus away had NULL deep_stats_json in Summary)
        _base_team_stats(event_id=2, team_id=384, deep_stats_json=env_completed),
        _base_team_stats(event_id=2, team_id=359, home_away="away", deep_stats_json=None),
        # Event 3: only 1 team row stored
        _base_team_stats(event_id=3, team_id=384, deep_stats_json=env_completed),
        # Event 4: deep_state='pending' on match (even though child deep_stats_json landed early)
        _base_team_stats(event_id=4, team_id=384, deep_stats_json=env_completed),
        _base_team_stats(
            event_id=4, team_id=359, home_away="away", deep_stats_json=env_completed
        ),
        # Event 5: latest match is pending -> fenced out
        _base_team_stats(event_id=5, team_id=384, deep_stats_json=env_completed),
        _base_team_stats(
            event_id=5, team_id=359, home_away="away", deep_stats_json=env_completed
        ),
        # Event 6: both teams players_state='not_applicable' (plus team 384 had completed in old batch t1!)
        _base_team_stats(
            event_id=6, team_id=384, _ingested_at=t1, deep_stats_json=env_completed
        ),
        _base_team_stats(event_id=6, team_id=384, _ingested_at=t2, deep_stats_json=env_na),
        _base_team_stats(
            event_id=6,
            team_id=359,
            home_away="away",
            _ingested_at=t2,
            deep_stats_json=env_na,
        ),
        # Event 999: orphan (no row in espn_match)
        _base_team_stats(event_id=999, team_id=384, deep_stats_json=env_completed),
        # Event 1 in wrong season_year partition -> no cross-partition match
        _base_team_stats(
            event_id=1, season_year=2025, team_id=384, deep_stats_json=env_completed
        ),
    ]

    plays = [
        _base_play(event_id=eid, play_id=f"play-{eid}")
        for eid in (1, 2, 3, 4, 5, 6, 999)
    ] + [_base_play(event_id=1, season_year=2025, play_id="play-wrong-year")]

    lineups = [
        _base_lineup(event_id=eid, team_id=384, athlete_id=101, deep_stats_json=p_env_1)
        for eid in (1, 2, 3, 4, 5, 6, 999)
    ] + [
        # Unused bench player on valid Stage 2 match 1 -> NULL deep_stats_json -> excluded
        _base_lineup(event_id=1, team_id=384, athlete_id=102, deep_stats_json=None),
        # Wrong partition -> excluded
        _base_lineup(
            event_id=1,
            season_year=2025,
            team_id=384,
            athlete_id=101,
            deep_stats_json=p_env_1,
        ),
    ]

    out_p, _ = _run_sql("espn_match_plays", matches=matches, plays=plays)
    out_t, _ = _run_sql("espn_match_team_deep_stats", matches=matches, team_stats=team_stats)
    out_l, _ = _run_sql(
        "espn_match_player_deep_stats",
        matches=matches,
        team_stats=team_stats,
        lineups=lineups,
    )

    assert sorted(r["event_id"] for r in out_p) == [1, 2, 3, 6]
    assert sorted((r["event_id"], r["team_id"]) for r in out_t) == [
        (1, 359),
        (1, 384),
        (2, 384),
        (3, 384),
        (6, 359),
        (6, 384),
    ]
    # Only Event 1 has deep_state='completed' AND 2 team rows BOTH at players_state='completed'!
    assert [(r["event_id"], r["athlete_id"]) for r in out_l] == [(1, 101)]


def test_pre_unnest_dedup_prevents_batch_mixing_and_lineage_fallbacks() -> None:
    t1 = datetime(2026, 10, 31, 10, 0, 0)
    t2 = datetime(2026, 10, 31, 11, 0, 0)
    f1 = datetime(2026, 10, 31, 9, 0, 0)
    f2 = datetime(2026, 10, 31, 9, 30, 0)

    old_catalog = {
        "splits": {
            "categories": [
                {
                    "name": "offensive",
                    "stats": [
                        {
                            "name": "totalPasses",
                            "abbreviation": "PASS",
                            "value": 10.0,
                            "displayValue": "10",
                        },
                        {
                            "name": "staleBatchOnlyMetric",
                            "abbreviation": "OLD",
                            "value": 99.0,
                            "displayValue": "99",
                        },
                    ],
                }
            ]
        }
    }
    new_catalog = {
        "splits": {
            "categories": [
                {
                    "name": "offensive",
                    "stats": [
                        {
                            "name": "totalPasses",
                            "abbreviation": "PASS",
                            "value": 25.0,
                            "displayValue": "25",
                        },
                        {
                            "name": "freshBatchMetric",
                            "abbreviation": "NEW",
                            "value": 4.0,
                            "displayValue": "4",
                        },
                    ],
                }
            ]
        }
    }

    matches = [
        _base_match(competition_slug="eng.1", season_year=2026, event_id=401879300),
        _base_match(competition_slug="esp.1", season_year=2026, event_id=500001),
    ]

    # Team 384: tied _ingested_at=t2, _source_fetched_at=f2 -> higher _batch_id 'b-200' wins;
    # parser_version omitted from JSON envelope -> falls back to row-level 'espn-summary-fallback'.
    # Team 359: newer batch t2 has deep_stats_json=None -> must NOT resurrect t1 deep_stats_json!
    teams = [
        _base_team_stats(
            team_id=384,
            _ingested_at=t2,
            _source_fetched_at=f1,
            _batch_id="b-999",
            deep_stats_json=_team_deep_envelope(old_catalog, has_xg=True),
        ),
        _base_team_stats(
            team_id=384,
            _ingested_at=t2,
            _source_fetched_at=f2,
            _batch_id="b-100",
            deep_stats_json=_team_deep_envelope(old_catalog, has_xg=True),
        ),
        _base_team_stats(
            team_id=384,
            _ingested_at=t2,
            _source_fetched_at=f2,
            _batch_id="b-200",
            parser_version="espn-summary-fallback",
            raw_uri="s3://raw/espn/team_row_uri.json.gz",
            deep_stats_json=_team_deep_envelope(
                new_catalog, has_xg=True, parser_version=None
            ),
        ),
        # Team 359: completed Stage 2 in another match (500001) vs invalidated NULL on 401879300
        _base_team_stats(
            team_id=359,
            home_away="away",
            _ingested_at=t1,
            _batch_id="b-100",
            deep_stats_json=_team_deep_envelope(old_catalog, has_xg=True),
        ),
        _base_team_stats(
            team_id=359,
            home_away="away",
            _ingested_at=t2,
            _batch_id="b-200",
            deep_stats_json=None,
        ),
        # NULL key row dropped
        _base_team_stats(
            team_id=None,
            deep_stats_json=_team_deep_envelope(new_catalog, has_xg=True),
        ),
        # Partition esp.1 2026 (both teams completed Stage 2)
        _base_team_stats(
            competition_slug="esp.1",
            event_id=500001,
            team_id=86,
            home_away="home",
            deep_stats_json=_team_deep_envelope(new_catalog, has_xg=True),
        ),
        _base_team_stats(
            competition_slug="esp.1",
            event_id=500001,
            team_id=83,
            home_away="away",
            deep_stats_json=_team_deep_envelope(new_catalog, has_xg=True),
        ),
    ]

    lineups = [
        # Athlete 241187 in esp.1 500001: b-100 has old_catalog, b-200 has new_catalog without JSON parser_version/raw_uri
        _base_lineup(
            competition_slug="esp.1",
            event_id=500001,
            team_id=86,
            athlete_id=241187,
            _ingested_at=t1,
            _batch_id="b-100",
            deep_stats_json=_player_deep_envelope(
                old_catalog, athlete_id=241187, has_xg=True
            ),
        ),
        _base_lineup(
            competition_slug="esp.1",
            event_id=500001,
            team_id=86,
            athlete_id=241187,
            _ingested_at=t2,
            _batch_id="b-200",
            parser_version="espn-lineup-fallback",
            raw_uri="s3://raw/espn/lineup_fallback_uri.json.gz",
            deep_stats_json=_player_deep_envelope(
                new_catalog,
                athlete_id=241187,
                has_xg=True,
                player_raw_uri=None,
                parser_version=None,
            ),
        ),
        # Athlete 300853: older batch had deep_stats_json, newer batch has None -> must NOT resurrect!
        _base_lineup(
            competition_slug="esp.1",
            event_id=500001,
            team_id=86,
            athlete_id=300853,
            _ingested_at=t1,
            _batch_id="b-100",
            deep_stats_json=_player_deep_envelope(
                old_catalog, athlete_id=300853, has_xg=True
            ),
        ),
        _base_lineup(
            competition_slug="esp.1",
            event_id=500001,
            team_id=86,
            athlete_id=300853,
            _ingested_at=t2,
            _batch_id="b-200",
            deep_stats_json=None,
        ),
        # NULL athlete_id dropped
        _base_lineup(
            competition_slug="esp.1",
            event_id=500001,
            team_id=86,
            athlete_id=None,
            deep_stats_json=_player_deep_envelope(
                new_catalog, athlete_id=999, has_xg=True
            ),
        ),
    ]

    plays = [
        _base_play(play_id="dup-1", text="Old", _ingested_at=t2, _source_fetched_at=f2, _batch_id="b-1"),
        _base_play(play_id="dup-1", text="New", _ingested_at=t2, _source_fetched_at=f2, _batch_id="b-2"),
        _base_play(play_id=None, text="Null key"),
    ]

    out_p, _ = _run_sql("espn_match_plays", matches=matches, plays=plays)
    assert [(r["play_id"], r["text"]) for r in out_p] == [("dup-1", "New")]

    out_t_eng, _ = _run_sql(
        "espn_match_team_deep_stats",
        matches=matches,
        team_stats=teams,
        where_clause="competition_slug = 'eng.1' AND season_year = 2026",
    )
    # Team 359 invalidated to None; Team 384 has ONLY new_catalog (staleBatchOnlyMetric absent!)
    assert {r["team_id"] for r in out_t_eng} == {384}
    assert {r["stat_name"]: r["stat_value"] for r in out_t_eng} == {
        "totalPasses": 25.0,
        "freshBatchMetric": 4.0,
    }
    assert all(r["_parser_version"] == "espn-summary-fallback" for r in out_t_eng)
    assert all(r["_raw_uri"] == "s3://raw/espn/team_row_uri.json.gz" for r in out_t_eng)

    out_l, _ = _run_sql(
        "espn_match_player_deep_stats",
        matches=matches,
        team_stats=teams,
        lineups=lineups,
    )
    assert {r["athlete_id"] for r in out_l} == {241187}
    assert {r["stat_name"]: r["stat_value"] for r in out_l} == {
        "totalPasses": 25.0,
        "freshBatchMetric": 4.0,
    }
    assert all(r["_parser_version"] == "espn-lineup-fallback" for r in out_l)
    assert all(r["_raw_uri"] == "s3://raw/espn/lineup_fallback_uri.json.gz" for r in out_l)
