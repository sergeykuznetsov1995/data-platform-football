"""Regression tests for Silver/Gold SQL fan-out, metric, scope, and type fixes."""

from __future__ import annotations

import json
import os
import re
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

PROJECT_ROOT = Path(__file__).resolve().parents[3]
SILVER_DIR = PROJECT_ROOT / "dags" / "sql" / "silver"
GOLD_DIR = PROJECT_ROOT / "dags" / "sql" / "gold"

_DAGS_DIR = PROJECT_ROOT / "dags"
if str(_DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(_DAGS_DIR))
os.environ.setdefault(
    "MEDALLION_CONFIG_DIR", str(PROJECT_ROOT / "configs" / "medallion")
)

pytestmark = pytest.mark.unit


def _strip_comments(sql: str) -> str:
    return "\n".join(
        line for line in sql.splitlines() if not line.lstrip().startswith("--")
    )


def _collapse_call(sql: str, fn_name: str) -> str:
    out = []
    i = 0
    n = len(sql)
    while i < n:
        if sql[i : i + len(fn_name)].lower() == fn_name.lower():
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


def _transpile_iceberg(sql: str) -> str:
    stmts = sqlglot.transpile(sql, read="trino", write="duckdb")
    assert stmts
    out = stmts[0]
    out = re.sub(r"NORMALIZE\((.*?),\s*NFD\)", r"strip_accents(\1)", out)
    return (
        out.replace("iceberg.bronze.", "bronze.")
        .replace("iceberg.silver.", "silver.")
        .replace("iceberg.gold.", "gold.")
        .replace("iceberg.ops.", "ops.")
    )


# ---------------------------------------------------------------------------
# Group 1 (SGR-P0-04): fct_shot cross-league fan-out & fct_shot_audit spine
# ---------------------------------------------------------------------------


def test_fct_shot_cross_league_bridge_no_fanout():
    con = duckdb.connect()
    for sch in ("bronze", "silver", "gold", "ops"):
        con.execute(f"CREATE SCHEMA {sch}")
    con.execute(
        """
        CREATE TABLE ops.understat_ingest_manifest_v1 (
            contract_version VARCHAR, league VARCHAR, season VARCHAR,
            batch_id VARCHAR, status VARCHAR, completed_at VARCHAR, attempt_id VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE bronze.understat_schedule (
            game_id BIGINT, date TIMESTAMP, home_team VARCHAR, away_team VARCHAR,
            league VARCHAR, season VARCHAR, _ingested_at TIMESTAMP, _batch_id VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.fbref_match_enriched (
            match_id VARCHAR, date DATE, home VARCHAR, away VARCHAR, league VARCHAR
        )
        """
    )
    con.execute("CREATE TABLE gold.dim_match (match_id VARCHAR)")
    con.execute(
        """
        CREATE TABLE silver.xref_team (
            source VARCHAR, source_id VARCHAR, league VARCHAR,
            canonical_id VARCHAR, confidence VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.understat_shots (
            shot_id VARCHAR, understat_game_id BIGINT, team_id VARCHAR,
            player_id VARCHAR, assist_player_id VARCHAR, minute INTEGER,
            x DOUBLE, y DOUBLE, body_part VARCHAR, situation VARCHAR,
            xg DOUBLE, result VARCHAR, is_goal BOOLEAN, shot_source VARCHAR,
            league VARCHAR, season VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.sofascore_shots (
            shot_id VARCHAR, match_id VARCHAR, team_id VARCHAR, player_id VARCHAR,
            minute INTEGER, x DOUBLE, y DOUBLE, body_part VARCHAR, situation VARCHAR,
            xg DOUBLE, xgot DOUBLE, result VARCHAR, is_goal BOOLEAN, is_sot BOOLEAN,
            shot_source VARCHAR, league VARCHAR, season VARCHAR
        )
        """
    )

    # Same canonical team slugs & same date across TWO leagues — must NOT cross-bridge!
    con.execute(
        """
        INSERT INTO bronze.understat_schedule VALUES
            (900, TIMESTAMP '2025-08-15 19:00:00', 'Arsenal', 'Chelsea',
             'ENG-Premier League', '2526', TIMESTAMP '2025-09-01 00:00:00', 'b1'),
            (900, TIMESTAMP '2025-08-15 19:00:00', 'Arsenal', 'Chelsea',
             'ESP-La Liga', '2526', TIMESTAMP '2025-09-01 00:00:00', 'b2')
        """
    )
    con.execute(
        """
        INSERT INTO silver.fbref_match_enriched VALUES
            ('eng_hex1', DATE '2025-08-15', 'Arsenal', 'Chelsea', 'ENG-Premier League'),
            ('esp_hex2', DATE '2025-08-15', 'Arsenal', 'Chelsea', 'ESP-La Liga')
        """
    )
    con.execute("INSERT INTO gold.dim_match VALUES ('eng_hex1'), ('esp_hex2')")
    con.execute(
        """
        INSERT INTO silver.xref_team VALUES
            ('understat', 'Arsenal', 'ENG-Premier League', 'arsenal', 'exact'),
            ('understat', 'Chelsea', 'ENG-Premier League', 'chelsea', 'exact'),
            ('fbref',     'Arsenal', 'ENG-Premier League', 'arsenal', 'exact'),
            ('fbref',     'Chelsea', 'ENG-Premier League', 'chelsea', 'exact'),
            ('understat', 'Arsenal', 'ESP-La Liga', 'arsenal', 'exact'),
            ('understat', 'Chelsea', 'ESP-La Liga', 'chelsea', 'exact'),
            ('fbref',     'Arsenal', 'ESP-La Liga', 'arsenal', 'exact'),
            ('fbref',     'Chelsea', 'ESP-La Liga', 'chelsea', 'exact')
        """
    )
    con.execute(
        """
        INSERT INTO silver.understat_shots VALUES
            ('s_eng', 900, 'arsenal', 'fb_p1', NULL, 12, 0.9, 0.5, 'foot',
             'open_play', 0.35, 'goal', TRUE, 'understat_v1', 'ENG-Premier League', '2526')
        """
    )

    sql = _transpile_iceberg((GOLD_DIR / "fct_shot.sql").read_text(encoding="utf-8"))
    rows = con.execute(sql).fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "s_eng"
    assert rows[0][1] == "eng_hex1"


def test_fct_shot_audit_excludes_sofascore_fallback_self_comparison():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA gold")
    con.execute("CREATE SCHEMA silver")
    con.execute(
        """
        CREATE TABLE gold.fct_shot (
            match_id VARCHAR, team_id VARCHAR, xg DOUBLE, result VARCHAR,
            shot_source VARCHAR, league VARCHAR, season VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.sofascore_shots (
            match_id VARCHAR, team_id VARCHAR, xg DOUBLE, result VARCHAR,
            league VARCHAR, season VARCHAR
        )
        """
    )
    con.execute(
        """
        INSERT INTO gold.fct_shot VALUES
            ('m_us', 'arsenal', 0.40, 'goal', 'understat_v1', 'ENG-Premier League', '2526'),
            ('m_ss_fallback', 'chelsea', 0.25, 'saved', 'sofascore_v1', 'ENG-Premier League', '2526')
        """
    )
    con.execute(
        """
        INSERT INTO silver.sofascore_shots VALUES
            ('m_us', 'arsenal', 0.30, 'goal', 'ENG-Premier League', '2526'),
            ('m_ss_fallback', 'chelsea', 0.25, 'saved', 'ENG-Premier League', '2526')
        """
    )

    sql = _transpile_iceberg(
        (GOLD_DIR / "fct_shot_audit.sql").read_text(encoding="utf-8")
    )
    rows = con.execute(sql).fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "m_us"


# ---------------------------------------------------------------------------
# Group 2 & 5 (SGR-P0-05, SGR-P1-08): WhoScored Opta/SPADL & SofaScore penalty
# ---------------------------------------------------------------------------


def test_whoscored_player_match_opta_fouls_second_yellow_and_coord_dedup():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA bronze")
    con.execute(
        """
        CREATE TABLE bronze.whoscored_events_current (
            game_id DOUBLE, source_event_id BIGINT, period VARCHAR,
            minute BIGINT, second BIGINT, type VARCHAR, outcome_type VARCHAR,
            team_id DOUBLE, player_id DOUBLE, x DOUBLE, y DOUBLE,
            end_x DOUBLE, end_y DOUBLE, qualifiers VARCHAR,
            league VARCHAR, season VARCHAR, _ingested_at TIMESTAMP
        )
        """
    )
    q_2y = json.dumps([{"type": {"value": 0, "displayName": "SecondYellow"}}])
    q_red = json.dumps([{"type": {"value": 0, "displayName": "Red"}}])
    con.execute(
        """
        INSERT INTO bronze.whoscored_events_current VALUES
            -- Foul committed (Unsuccessful) vs foul drawn (Successful)
            (100.0, 1, 'FirstHalf', 10, 0, 'Foul', 'Unsuccessful', 13.0, 555.0, 40.0, 50.0, NULL, NULL, NULL, 'ENG-Premier League', '2526', TIMESTAMP '2026-05-08 12:00:00'),
            (100.0, 2, 'FirstHalf', 12, 0, 'Foul', 'Successful',   13.0, 555.0, 60.0, 50.0, NULL, NULL, NULL, 'ENG-Premier League', '2526', TIMESTAMP '2026-05-08 12:00:00'),
            -- SecondYellow AND straight Red both count in red_cards
            (100.0, 3, 'SecondHalf', 70, 0, 'Card', 'Successful', 13.0, 555.0, 50.0, 50.0, NULL, NULL, ?, 'ENG-Premier League', '2526', TIMESTAMP '2026-05-08 12:00:00'),
            (100.0, 4, 'SecondHalf', 80, 0, 'Card', 'Successful', 13.0, 555.0, 50.0, 50.0, NULL, NULL, ?, 'ENG-Premier League', '2526', TIMESTAMP '2026-05-08 12:00:00'),
            -- Two legacy NULL source_event_id passes in the same second with distinct coordinates must BOTH survive
            (100.0, NULL, 'FirstHalf', 5, 1, 'Pass', 'Successful', 13.0, 555.0, 20.0, 30.0, 25.0, 35.0, NULL, 'ENG-Premier League', '2526', TIMESTAMP '2026-05-08 12:00:00'),
            (100.0, NULL, 'FirstHalf', 5, 1, 'Pass', 'Successful', 13.0, 555.0, 25.0, 35.0, 40.0, 50.0, NULL, 'ENG-Premier League', '2526', TIMESTAMP '2026-05-08 12:00:00')
        """,
        [q_2y, q_red],
    )
    raw_sql = (SILVER_DIR / "whoscored_player_match_aggregate.sql").read_text(
        encoding="utf-8"
    )
    sql = raw_sql.replace("iceberg.bronze.", "bronze.")
    sql = re.sub(r"\bregexp_like\s*\(", "regexp_matches(", sql, flags=re.IGNORECASE)
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    row = dict(zip(cols, cur.fetchone()))
    assert row["fouls_committed"] == 1
    assert row["fouls_drawn"] == 1
    assert row["red_cards"] == 2
    assert row["second_yellow_cards"] == 1
    assert row["passes"] == 2


def test_whoscored_spadl_rollups_pass_family_fouls_touches_and_grain_collapse():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA silver")
    con.execute(
        """
        CREATE TABLE silver.whoscored_events_spadl (
            match_id VARCHAR, team_id_raw VARCHAR, player_id_raw VARCHAR,
            action_canonical VARCHAR, _action_source_note VARCHAR,
            outcome_success BOOLEAN, qualifiers_raw VARCHAR,
            x DOUBLE, y DOUBLE, league VARCHAR, season VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.xref_player (
            canonical_id VARCHAR, source_id VARCHAR, source VARCHAR,
            league VARCHAR, season VARCHAR, confidence VARCHAR
        )
        """
    )
    kp_q = json.dumps([{"type": {"value": 0, "displayName": "KeyPass"}}])
    con.execute(
        """
        INSERT INTO silver.whoscored_events_spadl VALUES
            ('100', '13', '555', 'pass',             'Pass', True,  NULL, 50.0, 50.0, 'ENG-Premier League', '2526'),
            ('100', '13', '555', 'cross',            'Pass', True,  ?,    88.0, 40.0, 'ENG-Premier League', '2526'),
            ('100', '13', '556', 'corner_crossed',   'Pass', False, ?,    99.0, 22.0, 'ENG-Premier League', '2526'),
            ('100', '13', '556', 'freekick_short',   'Pass', True,  NULL, 85.0, 50.0, 'ENG-Premier League', '2526'),
            ('100', '13', '556', 'shot_penalty',     'Goal', True,  NULL, 88.5, 50.0, 'ENG-Premier League', '2526'),
            ('100', '13', '555', 'foul',             'Foul', False, NULL, 20.0, 50.0, 'ENG-Premier League', '2526'),
            ('100', '13', '555', 'foul',             'Foul', True,  NULL, 20.0, 50.0, 'ENG-Premier League', '2526')
        """,
        [kp_q, kp_q],
    )
    # Both raw IDs 555 and 556 map to the SAME canonical_id in (league, season).
    con.execute(
        """
        INSERT INTO silver.xref_player VALUES
            ('fb_canon1', '555', 'whoscored', 'ENG-Premier League', '2526', 'name_alias'),
            ('fb_canon1', '556', 'whoscored', 'ENG-Premier League', '2526', 'name_alias')
        """
    )

    tm_sql = (SILVER_DIR / "whoscored_team_match.sql").read_text(encoding="utf-8")
    tm_sql = re.sub(
        r"\bregexp_like\s*\(",
        "regexp_matches(",
        tm_sql.replace("iceberg.silver.", "silver."),
        flags=re.IGNORECASE,
    )
    cur = con.execute(tm_sql)
    tm_row = dict(zip([d[0] for d in cur.description], cur.fetchone()))
    assert tm_row["pass_total"] == 4
    assert tm_row["pass_ok"] == 3
    assert tm_row["key_passes_ws"] == 2
    assert tm_row["fouls_committed"] == 1
    assert tm_row["defensive_actions_third"] == 1
    # cross (88,40), freekick_short (85,50), shot_penalty (88.5,50) are in box; corner_crossed is not in touches_in_box
    assert tm_row["touches_in_box"] == 3

    ps_sql = (SILVER_DIR / "whoscored_player_season_aggregate.sql").read_text(
        encoding="utf-8"
    )
    ps_sql = re.sub(
        r"\bregexp_like\s*\(",
        "regexp_matches(",
        ps_sql.replace("iceberg.silver.", "silver."),
        flags=re.IGNORECASE,
    )
    cur2 = con.execute(ps_sql)
    ps_rows = [dict(zip([d[0] for d in cur2.description], r)) for r in cur2.fetchall()]
    assert len(ps_rows) == 1
    assert ps_rows[0]["canonical_id"] == "fb_canon1"
    assert ps_rows[0]["pass_total"] == 4
    assert ps_rows[0]["pass_ok"] == 3
    assert ps_rows[0]["fouls_committed"] == 1
    assert ps_rows[0]["touches_in_box"] == 3


def test_fct_player_match_audit_penalty_diffs_use_penalty_goals():
    audit_sql = _strip_comments(
        (GOLD_DIR / "fct_player_match_audit.sql").read_text(encoding="utf-8")
    )
    assert re.search(
        r"fb\.penalty_goals\s+AS\s+DOUBLE\)\s*-\s*CAST\(ss\.penalty_goals\s+AS\s+DOUBLE\)\)\s+AS\s+penalty_goals_diff_ss",
        audit_sql,
    )
    assert re.search(
        r"COALESCE\(ss\.penalties_missed,\s*0\)\s*\+\s*ss\.penalty_goals",
        audit_sql,
    )


# ---------------------------------------------------------------------------
# Group 3 & 5 (SGR-P0-06, SGR-P1-08): Scope gating & xref deduplication
# ---------------------------------------------------------------------------


def test_fct_standings_scope_gating_tiebreak_and_multigroup_dedup():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA silver")
    con.execute("CREATE SCHEMA gold")
    con.execute(
        """
        CREATE TABLE silver.sofascore_league_table (
            team_name VARCHAR, played INTEGER, wins INTEGER, draws INTEGER,
            losses INTEGER, goals_for INTEGER, goals_against INTEGER,
            goal_diff INTEGER, points INTEGER, group_id VARCHAR,
            _bronze_ingested_at TIMESTAMP, league VARCHAR, season VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.xref_team (
            source VARCHAR, source_id VARCHAR, canonical_id VARCHAR,
            league VARCHAR, season VARCHAR, confidence VARCHAR
        )
        """
    )
    con.execute("CREATE TABLE gold.dim_competition (league VARCHAR)")
    con.execute("INSERT INTO gold.dim_competition VALUES ('INT-World Cup')")
    con.execute("CREATE TABLE gold.dim_season (season VARCHAR)")
    con.execute("INSERT INTO gold.dim_season VALUES ('2026')")

    ts = TIMESTAMP = datetime(2026, 6, 20, 12, 0, 0)
    con.execute(
        """
        INSERT INTO silver.sofascore_league_table VALUES
            -- Tied on points/gd/gf: 'argentina' vs 'brazil' -> deterministic team_id ASC
            ('Brazil',    3, 2, 0, 1, 5, 2, 3, 6, 'Group A', ?, 'INT-World Cup', '2026'),
            ('Argentina', 3, 2, 0, 1, 5, 2, 3, 6, 'Group A', ?, 'INT-World Cup', '2026'),
            -- Duplicate overall/knockout summary row for Brazil (NULL group_id) -> collapsed
            ('Brazil',    3, 2, 0, 1, 5, 2, 3, 6, NULL,      ?, 'INT-World Cup', '2026'),
            -- Out-of-scope competition row -> gated out by dim_competition
            ('Fake FC',   3, 3, 0, 0, 9, 0, 9, 9, NULL,      ?, 'OUT-League',    '2026')
        """,
        [ts, ts, ts, ts],
    )
    con.execute(
        """
        INSERT INTO silver.xref_team VALUES
            ('sofascore', 'Brazil',    'nt_brazil',    'INT-World Cup', '2026', 'exact'),
            ('sofascore', 'Argentina', 'nt_argentina', 'INT-World Cup', '2026', 'exact')
        """
    )
    sql = _transpile_iceberg((GOLD_DIR / "fct_standings.sql").read_text(encoding="utf-8"))
    cur = con.execute(sql)
    rows = [dict(zip([d[0] for d in cur.description], r)) for r in cur.fetchall()]
    assert len(rows) == 2
    by_pos = sorted(rows, key=lambda r: r["position"])
    assert [r["team_id"] for r in by_pos] == ["nt_argentina", "nt_brazil"]


def test_fct_lineup_seasonal_xref_prefers_non_orphan_and_gates_scope():
    con = duckdb.connect()
    for sch in ("bronze", "silver", "gold"):
        con.execute(f"CREATE SCHEMA {sch}")
    con.execute(
        """
        CREATE TABLE bronze.espn_schedule (
            league VARCHAR, season VARCHAR, game VARCHAR, game_id BIGINT, _ingested_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.espn_lineup (
            match_id VARCHAR, team VARCHAR, player VARCHAR, is_starter BOOLEAN,
            position VARCHAR, jersey_number INTEGER, league VARCHAR, season VARCHAR,
            _bronze_ingested_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.fbref_match_lineups (
            match_id VARCHAR, team VARCHAR, player VARCHAR, player_id VARCHAR,
            is_starter BOOLEAN, position VARCHAR, jersey_number INTEGER,
            league VARCHAR, season VARCHAR, _bronze_ingested_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.sofascore_player_match_aggregate (
            match_id VARCHAR, player_id VARCHAR, team_name VARCHAR,
            is_starter BOOLEAN, position VARCHAR, is_captain BOOLEAN,
            _bronze_ingested_at TIMESTAMP, league VARCHAR, season VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.whoscored_lineup (
            match_id VARCHAR, player_id VARCHAR, team_name VARCHAR,
            is_starter BOOLEAN, is_captain BOOLEAN, position VARCHAR,
            jersey_number INTEGER, _bronze_ingested_at TIMESTAMP,
            league VARCHAR, season VARCHAR
        )
        """
    )
    con.execute(
        "CREATE TABLE silver.xref_match (source VARCHAR, source_id VARCHAR, canonical_id VARCHAR, league VARCHAR, season VARCHAR, confidence VARCHAR)"
    )
    con.execute(
        "CREATE TABLE silver.xref_team (source VARCHAR, source_id VARCHAR, canonical_id VARCHAR, league VARCHAR, season VARCHAR, confidence VARCHAR)"
    )
    con.execute(
        "CREATE TABLE silver.xref_player (source VARCHAR, source_id VARCHAR, canonical_id VARCHAR, league VARCHAR, season VARCHAR, display_name VARCHAR, raw_team_name VARCHAR, confidence VARCHAR)"
    )
    con.execute("CREATE TABLE gold.dim_match (match_id VARCHAR)")
    con.execute("CREATE TABLE gold.dim_competition (league VARCHAR)")
    con.execute("INSERT INTO gold.dim_competition VALUES ('ENG-Premier League')")
    con.execute("CREATE TABLE gold.dim_season (season VARCHAR)")
    con.execute("INSERT INTO gold.dim_season VALUES ('2526')")

    con.execute(
        """
        INSERT INTO silver.xref_team VALUES
            ('sofascore', 'Arsenal', 'arsenal', 'ENG-Premier League', '2526', 'exact'),
            ('sofascore', 'Arsenal', 'arsenal', 'ENG-Premier League', '1516', 'exact')
        """
    )
    # Same SofaScore player_id 'ss_10' has wrong canonical in 2425, orphan + real in 2526
    con.execute(
        """
        INSERT INTO silver.xref_player VALUES
            ('sofascore', 'ss_10', 'fb_wrong_old', 'ENG-Premier League', '2425', NULL, NULL, 'exact'),
            ('sofascore', 'ss_10', 'ss_orphan_10', 'ENG-Premier League', '2526', NULL, NULL, 'orphan'),
            ('sofascore', 'ss_10', 'fb_real_2526', 'ENG-Premier League', '2526', NULL, NULL, 'exact')
        """
    )
    con.execute(
        """
        INSERT INTO silver.sofascore_player_match_aggregate VALUES
            ('m_in',  'ss_10', 'Arsenal', TRUE, 'F', FALSE, TIMESTAMP '2026-01-01 00:00:00', 'ENG-Premier League', '2526'),
            ('m_out', 'ss_10', 'Arsenal', TRUE, 'F', FALSE, TIMESTAMP '2026-01-01 00:00:00', 'ENG-Premier League', '1516')
        """
    )
    raw_sql = (GOLD_DIR / "fct_lineup.sql").read_text(encoding="utf-8")
    sql = _collapse_call(_collapse_call(raw_sql, "to_utf8"), "to_hex")
    sql = re.sub(r"\bxxhash64\b", "md5", sql, flags=re.IGNORECASE)
    sql = (
        sql.replace("iceberg.bronze.", "bronze.")
        .replace("iceberg.silver.", "silver.")
        .replace("iceberg.gold.", "gold.")
    )
    cur = con.execute(sql)
    rows = [dict(zip([d[0] for d in cur.description], r)) for r in cur.fetchall()]
    assert len(rows) == 1
    assert rows[0]["season"] == "2526"
    assert rows[0]["player_id"] == "fb_real_2526"


# ---------------------------------------------------------------------------
# Group 4 (SGR-P0-07, SGR-P2-02): MatchHistory dates/decimals & empty schemas
# ---------------------------------------------------------------------------


def test_matchhistory_two_digit_year_bad_date_wide_odds_and_euro_slug():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA bronze")
    con.execute("CREATE SCHEMA silver")
    mh_cols = [
        "match_date", "home_team", "away_team", "league", "season", "_ingested_at", "_batch_id",
        "odds_home_b365", "odds_draw_b365", "odds_away_b365",
        "odds_home_bw", "odds_draw_bw", "odds_away_bw",
        "iwh", "iwd", "iwa",
        "odds_home_ps", "odds_draw_ps", "odds_away_ps",
        "odds_home_wh", "odds_draw_wh", "odds_away_wh",
        "odds_home_vc", "odds_draw_vc", "odds_away_vc",
        "maxh", "maxd", "maxa", "avgh", "avgd", "avga",
        "b365ch", "b365cd", "b365ca", "bwch", "bwcd", "bwca",
        "iwch", "iwcd", "iwca", "psch", "pscd", "psca",
        "whch", "whcd", "whca", "vcch", "vccd", "vcca",
        "maxch", "maxcd", "maxca", "avgch", "avgcd", "avgca",
        "ahh", "b365ahh", "b365aha", "pahh", "paha", "maxahh", "maxaha", "avgahh", "avgaha",
        "ahch", "b365cahh", "b365caha", "pcahh", "pcaha", "maxcahh", "maxcaha", "avgcahh", "avgcaha",
        "b365>2.5", "b365<2.5", "p>2.5", "p<2.5", "max>2.5", "max<2.5", "avg>2.5", "avg<2.5",
        "b365c>2.5", "b365c<2.5", "pc>2.5", "pc<2.5", "maxc>2.5", "maxc<2.5", "avgc>2.5", "avgc<2.5",
    ]
    ddl = []
    for c in mh_cols:
        if c in ("match_date", "home_team", "away_team", "league", "_batch_id"):
            ddl.append(f'"{c}" VARCHAR')
        elif c == "season":
            ddl.append(f'"{c}" BIGINT')
        elif c == "_ingested_at":
            ddl.append(f'"{c}" TIMESTAMP')
        else:
            ddl.append(f'"{c}" DOUBLE')
    con.execute(f"CREATE TABLE bronze.matchhistory_results ({', '.join(ddl)})")
    con.execute(
        """
        CREATE TABLE silver.xref_match (
            canonical_id VARCHAR, source VARCHAR, source_id VARCHAR,
            league VARCHAR, season VARCHAR, confidence VARCHAR
        )
        """
    )
    # 1) 2-digit year '14/07/24' in EURO 2024 + wide longshot odd 1250.50 (>999.999)
    # 2) Corrupt date 'NOT_A_DATE' -> gracefully ignored via TRY()
    con.execute(
        """
        INSERT INTO bronze.matchhistory_results
            (match_date, home_team, away_team, league, season, _ingested_at, _batch_id,
             odds_home_b365, odds_draw_b365, odds_away_b365)
        VALUES
            ('14/07/24', 'Spain', 'England', 'INT-European Championship', 2024,
             TIMESTAMP '2026-05-01 00:00:00', 'b1', 2.40, 3.10, 1250.50),
            ('NOT_A_DATE', 'Spain', 'England', 'INT-European Championship', 2024,
             TIMESTAMP '2026-05-01 00:00:00', 'b1', 2.40, 3.10, 3.20)
        """
    )
    con.execute(
        """
        INSERT INTO silver.xref_match VALUES (
            'euro_final_hex', 'matchhistory',
            'mh_' || lower(md5('2024-07-14|spain|england|INT-European Championship|2024')),
            'INT-European Championship', '2024', 'date_team_match'
        )
        """
    )
    raw_sql = (SILVER_DIR / "matchhistory_match_odds.sql").read_text(encoding="utf-8")
    sql = _collapse_call(_collapse_call(raw_sql, "to_utf8"), "to_hex")
    sql = re.sub(r"\bxxhash64\b", "md5", sql, flags=re.IGNORECASE)
    sql = re.sub(r"\bdate_parse\b", "strptime", sql, flags=re.IGNORECASE)
    sql = sql.replace("iceberg.bronze.", "bronze.").replace("iceberg.silver.", "silver.")
    cur = con.execute(sql)
    rows = [dict(zip([d[0] for d in cur.description], r)) for r in cur.fetchall()]
    assert len(rows) == 1
    assert rows[0]["match_id_canonical"] == "euro_final_hex"
    assert rows[0]["season"] == "2024"
    assert rows[0]["odds_a"] == Decimal("1250.500")


def test_empty_fallback_schemas_match_timestamp6_and_varchar_joined():
    unavail_empty = _strip_comments(
        (GOLD_DIR / "fct_player_unavailable_empty.sql").read_text(encoding="utf-8")
    )
    assert re.search(
        r"CAST\(NULL\s+AS\s+TIMESTAMP\(6\)\)\s+AS\s+_silver_ingested_at",
        unavail_empty,
        re.IGNORECASE,
    )
    sofifa_empty = _strip_comments(
        (SILVER_DIR / "sofifa_player_profile_empty.sql").read_text(encoding="utf-8")
    )
    assert re.search(r"CAST\(NULL\s+AS\s+VARCHAR\)\s+AS\s+joined", sofifa_empty, re.IGNORECASE)
    assert re.search(
        r"CAST\(NULL\s+AS\s+TIMESTAMP\(6\)\)\s+AS\s+_bronze_ingested_at",
        sofifa_empty,
        re.IGNORECASE,
    )


# ---------------------------------------------------------------------------
# Group 6 (SGR-P1-06, P1-09, P1-10, P1-11, P2-03)
# ---------------------------------------------------------------------------


def test_capology_player_salaries_retains_historical_seasons():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA bronze")
    con.execute("CREATE SCHEMA silver")
    con.execute(
        """
        CREATE TABLE bronze.capology_player_salaries (
            player_slug VARCHAR, player_name VARCHAR, club_slug VARCHAR,
            club_name VARCHAR, position VARCHAR, currency VARCHAR,
            active BOOLEAN, loan BOOLEAN, weekly_gross_gbp DOUBLE,
            weekly_gross_eur DOUBLE, weekly_gross_usd DOUBLE,
            age BIGINT, status VARCHAR, verified BOOLEAN,
            league VARCHAR, season VARCHAR, _ingested_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.xref_player (
            canonical_id VARCHAR, source_id VARCHAR, source VARCHAR,
            league VARCHAR, season VARCHAR, confidence VARCHAR
        )
        """
    )
    for season in ("2324", "2425", "2526"):
        con.execute(
            """
            INSERT INTO bronze.capology_player_salaries VALUES
                ('bukayo-saka', 'Bukayo Saka', 'arsenal', 'Arsenal', 'FW', 'GBP',
                 TRUE, FALSE, 195000, 228000, 249000, 24, 'Active', TRUE,
                 'ENG-Premier League', ?, TIMESTAMP '2026-06-01 00:00:00')
            """,
            [season],
        )
    sql = _transpile_iceberg(
        (SILVER_DIR / "capology_player_salaries.sql").read_text(encoding="utf-8")
    )
    rows = con.execute(sql).fetchall()
    assert len(rows) == 3


@pytest.mark.parametrize(
    "rel_path,expected_pattern",
    [
        ("dags/sql/silver/sofascore_team_match.sql", r"PARTITION BY\s+game_id,\s*league,\s*season"),
        ("dags/sql/silver/sofascore_shots.sql", r"PARTITION BY\s+match_id,\s*shot_id,\s*league,\s*season"),
        ("dags/sql/silver/sofascore_player_ratings.sql", r"PARTITION BY\s+match_id,\s*player_id,\s*league,\s*season"),
        ("dags/sql/silver/whoscored_lineup.sql", r"PARTITION BY\s+game_id,\s*player_id,\s*league,\s*season"),
        ("dags/sql/silver/whoscored_player_unavailable.sql", r"PARTITION BY\s+mp\.league,\s*mp\.season,\s*mp\.game,\s*mp\.team,\s*mp\.player_id"),
        ("dags/sql/silver/understat_shots.sql", r"PARTITION BY\s+s\.shot_id,\s*s\.league,\s*CAST\(s\.season\s+AS\s+varchar\)"),
        ("dags/sql/silver/understat_player_match_aggregate.sql", r"PARTITION BY\s+s\.shot_id,\s*s\.league,\s*CAST\(s\.season\s+AS\s+varchar\)"),
        ("dags/sql/gold/fct_match_timeline.sql", r"PARTITION BY\s+game_id,\s*league,\s*season"),
    ],
)
def test_partition_by_includes_league_and_season(rel_path: str, expected_pattern: str):
    sql = _strip_comments((PROJECT_ROOT / rel_path).read_text(encoding="utf-8"))
    assert re.search(expected_pattern, sql, re.IGNORECASE), rel_path


def test_fct_player_unavailable_float_id_xref_bridges_and_dedup():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA silver")
    con.execute("CREATE SCHEMA gold")
    con.execute(
        """
        CREATE TABLE silver.whoscored_player_unavailable (
            match_id VARCHAR, match_date DATE, league VARCHAR, season VARCHAR,
            team_name VARCHAR, ws_player_id VARCHAR, player_name VARCHAR,
            reason VARCHAR, status VARCHAR, _bronze_ingested_at TIMESTAMP
        )
        """
    )
    con.execute(
        "CREATE TABLE silver.xref_team (source VARCHAR, source_id VARCHAR, canonical_id VARCHAR, league VARCHAR, season VARCHAR, confidence VARCHAR)"
    )
    con.execute(
        "CREATE TABLE silver.xref_player (source VARCHAR, source_id VARCHAR, canonical_id VARCHAR, league VARCHAR, season VARCHAR, confidence VARCHAR)"
    )
    con.execute(
        "CREATE TABLE gold.dim_match (match_id VARCHAR, match_date DATE, home_team_id VARCHAR, away_team_id VARCHAR, league VARCHAR, season VARCHAR)"
    )
    con.execute(
        "CREATE TABLE gold.dim_team (team_id VARCHAR, team_name VARCHAR, country VARCHAR, short_name VARCHAR)"
    )
    con.execute("CREATE TABLE gold.dim_player (player_id VARCHAR, player_name VARCHAR)")

    # 'Wolves' would slug to 'wolves' (missing 'wolverhampton_wanderers' without xref_team!)
    con.execute(
        """
        INSERT INTO silver.xref_team VALUES
            ('whoscored', 'Wolves', 'wolverhampton_wanderers', 'ENG-Premier League', '2526', 'name_alias')
        """
    )
    con.execute(
        """
        INSERT INTO gold.dim_match VALUES
            ('m_wol_ars', DATE '2025-08-20', 'wolverhampton_wanderers', 'arsenal', 'ENG-Premier League', '2526')
        """
    )
    con.execute(
        """
        INSERT INTO gold.dim_team VALUES
            ('wolverhampton_wanderers', 'Wolverhampton Wanderers', 'England', 'Wolves')
        """
    )
    # Player 1: resolved via xref_player using cleaned float ID '12345.0' -> '12345' -> 'fb_cunha' (plus duplicate row)
    # Player 2: orphan float ID '95408.0' -> 'ws_95408' (NOT 'ws_95408.0'!)
    con.execute(
        """
        INSERT INTO silver.xref_player VALUES
            ('whoscored', '12345', 'fb_cunha', 'ENG-Premier League', '2526', 'exact')
        """
    )
    con.execute(
        """
        INSERT INTO silver.whoscored_player_unavailable VALUES
            ('g1', DATE '2025-08-20', 'ENG-Premier League', '2526', 'Wolves', '12345.0', 'M. Cunha', 'injured',   'Out', TIMESTAMP '2025-08-19 10:00:00'),
            ('g1', DATE '2025-08-20', 'ENG-Premier League', '2526', 'Wolves', '12345.0', 'M. Cunha', 'suspended', 'Out', TIMESTAMP '2025-08-20 10:00:00'),
            ('g1', DATE '2025-08-20', 'ENG-Premier League', '2526', 'Wolves', '95408.0', 'New Kid',  'unfit',     'Out', TIMESTAMP '2025-08-20 10:00:00')
        """
    )
    sql = _transpile_iceberg(
        (GOLD_DIR / "fct_player_unavailable.sql").read_text(encoding="utf-8")
    )
    cur = con.execute(sql)
    rows = {
        r["player_id"]: r
        for r in (dict(zip([d[0] for d in cur.description], row)) for row in cur.fetchall())
    }
    assert set(rows) == {"fb_cunha", "ws_95408"}
    assert rows["fb_cunha"]["team_id"] == "wolverhampton_wanderers"
    assert rows["fb_cunha"]["reason"] == "suspension"


def test_fct_manager_stint_world_cup_2026_not_closed_by_split_2526():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA bronze")
    con.execute("CREATE SCHEMA silver")
    con.execute("CREATE SCHEMA gold")
    con.execute(
        """
        CREATE TABLE bronze.fbref_match_managers (
            match_id VARCHAR, league VARCHAR, season BIGINT,
            team VARCHAR, side VARCHAR, manager_name VARCHAR, source_season_id VARCHAR
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.fbref_match_enriched (
            match_id VARCHAR, date DATE, league VARCHAR, season BIGINT, home VARCHAR, away VARCHAR
        )
        """
    )
    con.execute("CREATE TABLE gold.dim_match (match_id VARCHAR)")
    con.execute(
        "CREATE TABLE silver.xref_manager (canonical_id VARCHAR, source VARCHAR, source_id VARCHAR, league VARCHAR, season VARCHAR, confidence VARCHAR)"
    )
    con.execute(
        "CREATE TABLE silver.xref_team (canonical_id VARCHAR, source VARCHAR, source_id VARCHAR, league VARCHAR, season VARCHAR, confidence VARCHAR)"
    )

    # 1) Luton relegated after PL 2425 (2024) -> should close when PL 2526 (2025) exists
    # 2) Arsenal active in PL 2526 (2025) -> is_current = True, valid_to = None
    # 3) Argentina in World Cup 2026 ('2026') -> MUST stay is_current = True, valid_to = None (NOT '2026' < '2526'!)
    con.execute(
        """
        INSERT INTO bronze.fbref_match_managers VALUES
            ('m_lut', 'ENG-Premier League', 2024, 'Luton Town', 'home', 'Rob Edwards', '2024-2025'),
            ('m_ars', 'ENG-Premier League', 2025, 'Arsenal',    'home', 'Mikel Arteta', '2025-2026'),
            ('m_arg', 'INT-World Cup',      2026, 'Argentina',  'home', 'Lionel Scaloni', '2026')
        """
    )
    con.execute(
        """
        INSERT INTO silver.fbref_match_enriched VALUES
            ('m_lut', DATE '2025-05-19', 'ENG-Premier League', 2024, 'Luton Town', 'Fulham'),
            ('m_ars', DATE '2025-08-17', 'ENG-Premier League', 2025, 'Arsenal',    'Wolves'),
            ('m_arg', DATE '2026-06-15', 'INT-World Cup',      2026, 'Argentina',  'Canada')
        """
    )
    con.execute("INSERT INTO gold.dim_match VALUES ('m_lut'), ('m_ars'), ('m_arg')")
    con.execute(
        """
        INSERT INTO silver.xref_manager VALUES
            ('rob_edwards',    'fbref', 'Rob Edwards',    'ENG-Premier League', '2425', 'exact'),
            ('mikel_arteta',   'fbref', 'Mikel Arteta',   'ENG-Premier League', '2526', 'exact'),
            ('lionel_scaloni', 'fbref', 'Lionel Scaloni', 'INT-World Cup',      '2026', 'exact')
        """
    )
    con.execute(
        """
        INSERT INTO silver.xref_team VALUES
            ('luton_town',   'fbref', 'Luton Town', 'ENG-Premier League', '2425', 'exact'),
            ('arsenal',      'fbref', 'Arsenal',    'ENG-Premier League', '2526', 'exact'),
            ('nt_argentina', 'fbref', 'Argentina',  'INT-World Cup',      '2026', 'exact')
        """
    )
    sql = _transpile_iceberg(
        (GOLD_DIR / "fct_manager_stint.sql").read_text(encoding="utf-8")
    )
    cur = con.execute(sql)
    by_team = {
        r["team_id"]: r
        for r in (dict(zip([d[0] for d in cur.description], row)) for row in cur.fetchall())
    }
    assert by_team["luton_town"]["is_current"] is False
    assert by_team["luton_town"]["valid_to"] == date(2025, 5, 20)
    assert by_team["arsenal"]["is_current"] is True
    assert by_team["arsenal"]["valid_to"] is None
    assert by_team["nt_argentina"]["is_current"] is True
    assert by_team["nt_argentina"]["valid_to"] is None


def test_transfermarkt_transfers_diacritics_null_unknown_and_v2_dedup():
    from utils.medallion_config import render_sql_template

    con = duckdb.connect()
    con.execute("CREATE SCHEMA bronze")
    con.execute("CREATE SCHEMA silver")
    con.execute(
        """
        CREATE TABLE bronze.transfermarkt_transfers (
            player_id VARCHAR, transfer_date DATE, season VARCHAR,
            from_club_id VARCHAR, from_club_name VARCHAR,
            to_club_id VARCHAR, to_club_name VARCHAR,
            fee_text VARCHAR, fee_eur DOUBLE, market_value_eur DOUBLE,
            is_upcoming BOOLEAN, league VARCHAR, _ingested_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE silver.xref_player (
            canonical_id VARCHAR, source VARCHAR, source_id VARCHAR,
            league VARCHAR, season VARCHAR, confidence VARCHAR
        )
        """
    )
    # Same transfer scraped in two different (league, season) partitions + accented club + NULL club
    con.execute(
        """
        INSERT INTO bronze.transfermarkt_transfers VALUES
            ('p1', DATE '2025-07-01', '2526', '13', 'Atletico Madrid', NULL, NULL, 'free transfer', NULL, 10000000, FALSE, 'ENG-Premier League', TIMESTAMP '2026-06-01 00:00:00'),
            ('p1', DATE '2025-07-01', '2425', '13', 'Atletico Madrid', NULL, NULL, 'free transfer', NULL, 10000000, FALSE, 'ESP-La Liga',        TIMESTAMP '2026-06-01 00:00:00')
        """
    )
    rendered = render_sql_template(
        SILVER_DIR / "transfermarkt_transfers.sql.j2",
        team_aliases_values_sql="('Atlético Madrid', 'Atlético Madrid')",
    )
    silver_sql = _transpile_iceberg(rendered)
    con.execute(f"CREATE TABLE silver.transfermarkt_transfers AS {silver_sql}")
    s_rows = con.execute("SELECT from_club_id_canonical, league, season FROM silver.transfermarkt_transfers").fetchall()
    assert len(s_rows) == 2
    assert {r[0] for r in s_rows} == {"atletico_madrid"}

    # Legacy Gold fct_transfer: NULL to_club_name -> 'tm_unknown' (never NULL)
    gold_legacy_sql = _transpile_iceberg(
        (GOLD_DIR / "fct_transfer.sql").read_text(encoding="utf-8")
    )
    g_rows = con.execute(gold_legacy_sql).fetchall()
    g_cols = [d[0] for d in con.description]
    assert len(g_rows) == 2
    for gr in (dict(zip(g_cols, r)) for r in g_rows):
        assert gr["from_team_id"] == "atletico_madrid"
        assert gr["to_team_id"] == "tm_unknown"

    # V2 Gold fct_transfer_v2: NULL club fallback + post-canonicalization dedup
    con.execute(
        """
        CREATE TABLE silver.transfermarkt_transfer_events_v2 (
            transfer_id VARCHAR, canonical_id VARCHAR, player_id VARCHAR,
            transfer_date DATE, event_season VARCHAR,
            from_club_id_canonical VARCHAR, from_club_id VARCHAR, from_club_name VARCHAR,
            to_club_id_canonical VARCHAR, to_club_id VARCHAR, to_club_name VARCHAR,
            fee_eur BIGINT, market_value_eur BIGINT, is_loan BOOLEAN,
            is_upcoming BOOLEAN, _bronze_ingested_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        INSERT INTO silver.transfermarkt_transfer_events_v2 VALUES
            ('tr_1', 'fb_p1', '10', DATE '2025-07-01', '2526', 'arsenal', '11', 'Arsenal', NULL, NULL, NULL, 100, 200, FALSE, FALSE, TIMESTAMP '2026-06-01 00:00:00'),
            ('tr_2', 'fb_p1', '10', DATE '2025-07-01', '2526', 'arsenal', '99', 'Arsenal FC', NULL, '', '-', 150, 200, FALSE, FALSE, TIMESTAMP '2026-06-02 00:00:00')
        """
    )
    v2_sql = _transpile_iceberg(
        (GOLD_DIR / "fct_transfer_v2.sql").read_text(encoding="utf-8")
    )
    v2_rows = con.execute(v2_sql).fetchall()
    v2_cols = [d[0] for d in con.description]
    assert len(v2_rows) == 1
    v2_row = dict(zip(v2_cols, v2_rows[0]))
    assert v2_row["transfer_id"] == "tr_2"
    assert v2_row["to_team_id"] == "tm_unknown"


def test_reverse_xref_team_ctes_are_grouped_to_prevent_fanout():
    from utils.medallion_config import render_fact_sql

    tm_sql = _strip_comments(
        render_fact_sql(GOLD_DIR / "fct_team_match.sql.j2", "fct_team_match")
    )
    tm_audit_sql = _strip_comments(
        (GOLD_DIR / "fct_team_match_audit.sql").read_text(encoding="utf-8")
    )
    ts_sql = _strip_comments(
        render_fact_sql(
            GOLD_DIR / "fct_team_season_stats.sql.j2", "fct_team_season_stats"
        )
    )
    ts_audit_sql = _strip_comments(
        (GOLD_DIR / "fct_team_season_stats_audit.sql").read_text(encoding="utf-8")
    )
    for body in (tm_sql, tm_audit_sql):
        assert body.count("GROUP BY canonical_id, league, season") >= 3
    assert ts_sql.count("GROUP BY canonical_id, league, season") >= 3
    assert ts_audit_sql.count("GROUP BY canonical_id, league, season") >= 2


def test_whoscored_spadl_and_fotmob_id_and_decimal_guards():
    spadl_sql = _strip_comments(
        (SILVER_DIR / "whoscored_events_spadl.sql").read_text(encoding="utf-8")
    )
    assert "CAST(CAST(game_id AS BIGINT) AS varchar)" in spadl_sql
    assert "CAST(CAST(source_event_id AS BIGINT) AS varchar)" in spadl_sql
    assert "CAST(CAST(team_event_id AS BIGINT) AS varchar)" in spadl_sql
    assert "CAST(CAST(related_team_event_id AS BIGINT) AS varchar)" in spadl_sql

    fm_transfers = _strip_comments(
        (SILVER_DIR / "fotmob_transfers.sql.j2").read_text(encoding="utf-8")
    )
    assert "NULLIF(c.player_id, 0) AS player_id" in fm_transfers
    assert "TRY_CAST(c.fee_value AS DECIMAL(38,8)) AS fee_value" in fm_transfers
    assert "TRY_CAST(c.market_value AS DECIMAL(38,8)) AS market_value" in fm_transfers

    fm_matches = _strip_comments(
        (SILVER_DIR / "fotmob_matches.sql.j2").read_text(encoding="utf-8")
    )
    assert "NULLIF(TRY_CAST(json_extract_scalar(m.match_facts_json, '$.playerOfTheMatch.id') AS BIGINT), 0)" in fm_matches

    fm_events = _strip_comments(
        (SILVER_DIR / "fotmob_match_events.sql.j2").read_text(encoding="utf-8")
    )
    assert "NULLIF(TRY_CAST(json_extract_scalar(v.event_j, '$.assistPlayerId') AS BIGINT), 0) AS assist_player_id" in fm_events

    fm_shots = _strip_comments(
        (SILVER_DIR / "fotmob_shots.sql.j2").read_text(encoding="utf-8")
    )
    assert "NULLIF(TRY_CAST(json_extract_scalar(v.shot_j, '$.keeperId') AS BIGINT), 0) AS keeper_id" in fm_shots
