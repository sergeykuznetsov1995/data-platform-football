"""
Unit tests for the unified match chronicle ``gold.fct_match_timeline`` (#427).

Pipeline under test:
  silver.fbref_match_events  (primary)   ──┐
                                            ├─► gold.fct_match_timeline
  silver.whoscored_events_spadl (fallback) ─┘

Per-match fallback gate: a match takes WhoScored events ONLY when it has zero
FBref events — no event-level cross-source dedup, no mixed-source matches.

We execute ``dags/sql/gold/fct_match_timeline.sql`` against an in-memory
DuckDB after a small text-substitution pass (Trino-only ``regexp_like``).

CAVEAT: DuckDB tolerates same-level SELECT-alias references inside OVER()
that Trino rejects (COLUMN_NOT_FOUND) — these tests do NOT validate that.
Run ``EXPLAIN (TYPE VALIDATE)`` against live Trino as a separate step.

Synthetic dataset:
  * M1 — FBref-rich match (Liverpool vs Arsenal): goal+assist, penalty,
    own_goal (credited side), yellow / second yellow, substitution,
    stoppage-time events ('45+2', '90+4') — PLUS overlapping WhoScored
    events for the same bridged game_id=1 that the gate must drop.
  * M2 — WhoScored-only match (Chelsea vs Fulham, game_id=2 bridged via
    schedule+enriched): goal+assist, penalty goal, penalty miss, own goal
    (Opta side flip), yellow card in first-half stoppage (0-based cumulative
    minute 48 → +1 → 45+4, #521), SubstitutionOff/On pair (one timeline row).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, List

import pytest


PROJECT_ROOT = Path(__file__).resolve().parents[3]
GOLD_PATH = PROJECT_ROOT / "dags" / "sql" / "gold" / "fct_match_timeline.sql"

pytestmark = pytest.mark.unit

EVENT_TYPE_DICT = {
    "goal", "own_goal", "penalty_goal", "penalty_missed",
    "yellow_card", "second_yellow", "red_card", "substitution",
}


# ---------------------------------------------------------------------------
# Trino → DuckDB translation helpers
# ---------------------------------------------------------------------------

_ICEBERG_TO_LOCAL = {
    "iceberg.silver.fbref_match_events":     "silver_fbref_match_events",
    "iceberg.silver.whoscored_events_spadl": "silver_whoscored_events_spadl",
    "iceberg.bronze.whoscored_schedule_current": "bronze_whoscored_schedule",
    "iceberg.bronze.whoscored_schedule":     "bronze_whoscored_schedule",
    "iceberg.silver.fbref_match_enriched":   "silver_fbref_match_enriched",
    "iceberg.silver.xref_match":             "silver_xref_match",
    "iceberg.silver.xref_team":              "silver_xref_team",
    "iceberg.silver.xref_player":            "silver_xref_player",
    "iceberg.gold.dim_competition":          "gold_dim_competition",
    "iceberg.gold.dim_season":               "gold_dim_season",
}


def _translate(sql: str) -> str:
    sql = sql.replace(
        "iceberg.gold.dim_match",
        "(SELECT DISTINCT match_id FROM silver_fbref_match_enriched)",
    )
    for k, v in _ICEBERG_TO_LOCAL.items():
        sql = sql.replace(k, v)
    sql = re.sub(r"\bregexp_like\s*\(", "regexp_matches(", sql, flags=re.IGNORECASE)
    sql = sql.replace("timestamp(6)", "timestamp")
    return sql


# ---------------------------------------------------------------------------
# Fixture / schema setup
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def duck_conn():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    yield con
    con.close()


@pytest.fixture(autouse=True)
def _reset_schemas(duck_conn):
    for tbl in (
        "silver_fbref_match_events", "silver_whoscored_events_spadl",
        "bronze_whoscored_schedule", "silver_fbref_match_enriched",
        "silver_xref_match", "silver_xref_team", "silver_xref_player",
        "gold_dim_competition", "gold_dim_season",
    ):
        duck_conn.execute(f"DROP TABLE IF EXISTS {tbl}")

    duck_conn.execute(
        """
        CREATE TABLE silver_fbref_match_events (
            match_id            VARCHAR,
            minute              VARCHAR,
            event_type          VARCHAR,
            player              VARCHAR,
            player_id           VARCHAR,
            team                VARCHAR,
            team_side           VARCHAR,
            secondary_player    VARCHAR,
            secondary_player_id VARCHAR,
            event_phase         VARCHAR GENERATED ALWAYS AS (
                CASE
                    WHEN event_type IN ('penalty', 'penalty_missed')
                     AND COALESCE(TRIM(minute), '') = '' THEN 'shootout'
                    WHEN TRY_CAST(split_part(minute, '+', 1) AS INTEGER) > 90
                        THEN 'extra_time'
                    WHEN COALESCE(TRIM(minute), '') <> '' THEN 'regulation'
                    ELSE 'unknown'
                END
            ),
            _bronze_ingested_at TIMESTAMP,
            league              VARCHAR,
            season              VARCHAR
        )
        """
    )
    # #736: timeline now reads silver.whoscored_events_spadl (one-hop), not
    # bronze. Only the columns the WS-fallback CTE consumes are mirrored; silver
    # already pre-casts the double ids to varchar and is deduped upstream.
    duck_conn.execute(
        """
        CREATE TABLE silver_whoscored_events_spadl (
            match_id              VARCHAR,
            period                VARCHAR,
            minute                BIGINT,
            second                INTEGER,
            _action_source_note   VARCHAR,
            qualifiers_raw        VARCHAR,
            player_id_raw         VARCHAR,
            related_player_id_raw VARCHAR,
            team_name_raw         VARCHAR,
            league                VARCHAR,
            season                VARCHAR,
            _bronze_ingested_at   TIMESTAMP
        )
        """
    )
    duck_conn.execute(
        """
        CREATE TABLE bronze_whoscored_schedule (
            game_id      BIGINT,
            date         TIMESTAMP,
            home_team    VARCHAR,
            away_team    VARCHAR,
            league       VARCHAR,
            season       VARCHAR,
            _ingested_at TIMESTAMP
        )
        """
    )
    duck_conn.execute(
        """
        CREATE TABLE silver_fbref_match_enriched (
            match_id  VARCHAR,
            league    VARCHAR,
            home      VARCHAR,
            away      VARCHAR,
            date      DATE
        )
        """
    )
    duck_conn.execute(
        """
        CREATE TABLE silver_xref_match (
            source        VARCHAR,
            source_id     VARCHAR,
            canonical_id  VARCHAR,
            league        VARCHAR,
            season        VARCHAR
        )
        """
    )
    duck_conn.execute(
        """
        CREATE TABLE silver_xref_team (
            source        VARCHAR,
            source_id     VARCHAR,
            canonical_id  VARCHAR,
            league        VARCHAR,
            season        VARCHAR,
            confidence    VARCHAR DEFAULT 'name_alias'
        )
        """
    )
    duck_conn.execute("CREATE TABLE gold_dim_competition (league VARCHAR)")
    duck_conn.execute("INSERT INTO gold_dim_competition VALUES ('ENG-Premier League')")
    duck_conn.execute("CREATE TABLE gold_dim_season (season VARCHAR)")
    duck_conn.execute("INSERT INTO gold_dim_season VALUES ('2324'), ('2425'), ('2526')")
    duck_conn.execute(
        """
        CREATE TABLE silver_xref_player (
            source        VARCHAR,
            source_id     VARCHAR,
            canonical_id  VARCHAR,
            league        VARCHAR,
            season        VARCHAR
        )
        """
    )
    yield


def _ws_qualifiers(display: str) -> str:
    """JSON-style qualifiers literal that regexp_matches understands."""
    return f'[{{"type": {{"value": 1, "displayName": "{display}"}}}}]'


_TS = "TIMESTAMP '2026-06-11 12:00:00'"
_LG = "ENG-Premier League"


def _seed_corpus(duck_conn) -> None:
    # ---- M1: FBref-rich match (Liverpool home vs Arsenal away) ----
    # FBref substitution convention: player_id = ON, secondary_player_id = OFF.
    # FBref own_goal convention: team/team_side = CREDITED side, player = striker
    # from the opposite team.
    duck_conn.execute(
        f"""
        INSERT INTO silver_fbref_match_events VALUES
          ('M1', '10',   'goal',               'P1', 'fb_p1', 'Liverpool', 'home',
           'P2', 'fb_p2', {_TS}, '{_LG}', '2425'),
          ('M1', '30',   'penalty',            'P9', 'fb_p9', 'Arsenal',   'away',
           NULL, NULL,   {_TS}, '{_LG}', '2425'),
          ('M1', '45+2', 'yellow_card',        'P8', 'fb_p8', 'Liverpool', 'home',
           NULL, NULL,   {_TS}, '{_LG}', '2425'),
          ('M1', '55',   'own_goal',           'P3', 'fb_p3', 'Liverpool', 'home',
           NULL, NULL,   {_TS}, '{_LG}', '2425'),
          ('M1', '60',   'substitution',       'P4', 'fb_p4', 'Liverpool', 'home',
           'P5', 'fb_p5', {_TS}, '{_LG}', '2425'),
          ('M1', '70',   'yellow_card',        'P6', 'fb_p6', 'Arsenal',   'away',
           NULL, NULL,   {_TS}, '{_LG}', '2425'),
          ('M1', '80',   'second_yellow_card', 'P6', 'fb_p6', 'Arsenal',   'away',
           NULL, NULL,   {_TS}, '{_LG}', '2425'),
          ('M1', '90+4', 'goal',               'P7', 'fb_p7', 'Arsenal',   'away',
           NULL, NULL,   {_TS}, '{_LG}', '2425')
        """
    )

    # WhoScored events for the SAME match (game_id=1 bridges to M1) — the
    # per-match fallback gate must drop ALL of them.
    yellow_q = _ws_qualifiers("Yellow")
    duck_conn.execute(
        f"""
        INSERT INTO silver_whoscored_events_spadl VALUES
          ('1', 'FirstHalf', 10, 0, 'Goal', '[]', '1000', NULL,
           'Liverpool', '{_LG}', '2425', {_TS}),
          ('1', 'FirstHalf', 30, 0, 'Card', ?, '1001', NULL,
           'Arsenal', '{_LG}', '2425', {_TS})
        """,
        [yellow_q],
    )

    # ---- M2: WhoScored-only match (Chelsea home vs Fulham away) ----
    # Opta own_goal convention: event sits on the STRIKER's team (Fulham) —
    # the credit must flip to Chelsea. 0-based cumulative minute: FirstHalf 48
    # → +1 → 45+4 (#521).
    duck_conn.execute(
        f"""
        INSERT INTO silver_whoscored_events_spadl VALUES
          ('2', 'FirstHalf',  9, 30, 'Goal', '[]', '2001', '2002',
           'Chelsea', '{_LG}', '2425', {_TS}),
          ('2', 'FirstHalf', 48,  0, 'Card', ?, '2006', NULL,
           'Fulham', '{_LG}', '2425', {_TS}),
          ('2', 'SecondHalf', 50, 0, 'Goal', ?, '2003', NULL,
           'Fulham', '{_LG}', '2425', {_TS}),
          ('2', 'SecondHalf', 60, 0, 'SavedShot', ?, '2004', NULL,
           'Chelsea', '{_LG}', '2425', {_TS}),
          ('2', 'SecondHalf', 65, 0, 'SubstitutionOff', '[]', '2007', '2008',
           'Chelsea', '{_LG}', '2425', {_TS}),
          ('2', 'SecondHalf', 65, 0, 'SubstitutionOn', '[]', '2008', '2007',
           'Chelsea', '{_LG}', '2425', {_TS}),
          ('2', 'SecondHalf', 70, 0, 'Goal', ?, '2005', NULL,
           'Fulham', '{_LG}', '2425', {_TS})
        """,
        [
            yellow_q,
            _ws_qualifiers("Penalty"),
            _ws_qualifiers("Penalty"),
            _ws_qualifiers("OwnGoal"),
        ],
    )

    # WS schedule (bridge spine).
    duck_conn.execute(
        f"""
        INSERT INTO bronze_whoscored_schedule VALUES
          (1, TIMESTAMP '2024-08-15 19:00:00', 'Liverpool', 'Arsenal',
           '{_LG}', '2425', {_TS}),
          (2, TIMESTAMP '2024-08-16 19:00:00', 'Chelsea', 'Fulham',
           '{_LG}', '2425', {_TS})
        """
    )

    # FBref enriched: bridge targets.
    duck_conn.execute(
        f"""
        INSERT INTO silver_fbref_match_enriched VALUES
          ('M1', '{_LG}', 'Liverpool', 'Arsenal', DATE '2024-08-15'),
          ('M2', '{_LG}', 'Chelsea',   'Fulham',  DATE '2024-08-16')
        """
    )

    # xref_team — both sources resolve to the same canonical slug.
    duck_conn.execute(
        f"""
        INSERT INTO silver_xref_team (source, source_id, canonical_id, league, season) VALUES
          ('fbref',     'Liverpool', 'liverpool', '{_LG}', '2425'),
          ('fbref',     'Arsenal',   'arsenal',   '{_LG}', '2425'),
          ('fbref',     'Chelsea',   'chelsea',   '{_LG}', '2425'),
          ('fbref',     'Fulham',    'fulham',    '{_LG}', '2425'),
          ('whoscored', 'Liverpool', 'liverpool', '{_LG}', '2425'),
          ('whoscored', 'Arsenal',   'arsenal',   '{_LG}', '2425'),
          ('whoscored', 'Chelsea',   'chelsea',   '{_LG}', '2425'),
          ('whoscored', 'Fulham',    'fulham',    '{_LG}', '2425')
        """
    )

    # xref_player.
    duck_conn.execute(
        f"""
        INSERT INTO silver_xref_player VALUES
          ('fbref',     'fb_p1', 'p1', '{_LG}', '2425'),
          ('fbref',     'fb_p2', 'p2', '{_LG}', '2425'),
          ('fbref',     'fb_p3', 'p3', '{_LG}', '2425'),
          ('fbref',     'fb_p4', 'p4', '{_LG}', '2425'),
          ('fbref',     'fb_p5', 'p5', '{_LG}', '2425'),
          ('fbref',     'fb_p6', 'p6', '{_LG}', '2425'),
          ('fbref',     'fb_p7', 'p7', '{_LG}', '2425'),
          ('fbref',     'fb_p8', 'p8', '{_LG}', '2425'),
          ('fbref',     'fb_p9', 'p9', '{_LG}', '2425'),
          ('whoscored', '2001', 'c2001', '{_LG}', '2425'),
          ('whoscored', '2002', 'c2002', '{_LG}', '2425'),
          ('whoscored', '2003', 'c2003', '{_LG}', '2425'),
          ('whoscored', '2004', 'c2004', '{_LG}', '2425'),
          ('whoscored', '2005', 'c2005', '{_LG}', '2425'),
          ('whoscored', '2006', 'c2006', '{_LG}', '2425'),
          ('whoscored', '2007', 'c2007', '{_LG}', '2425'),
          ('whoscored', '2008', 'c2008', '{_LG}', '2425')
        """
    )

    # xref_match: empty (COALESCE falls back to the raw match_id).


def _run_gold(duck_conn) -> List[Dict[str, Any]]:
    sql = _translate(GOLD_PATH.read_text(encoding="utf-8"))
    cur = duck_conn.execute(sql)
    cols = [d[0] for d in cur.description]
    rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    return sorted(rows, key=lambda r: (r["match_id"], r["event_seq"]))


def _match_rows(out, match_id):
    return [r for r in out if r["match_id"] == match_id]


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestFctMatchTimeline:

    def test_event_seq_dense_and_monotonic(self, duck_conn):
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        m1, m2 = _match_rows(out, "M1"), _match_rows(out, "M2")
        assert len(m1) == 8, m1
        assert len(m2) == 6, m2
        assert [r["event_seq"] for r in m1] == list(range(1, 9))
        assert [r["event_seq"] for r in m2] == list(range(1, 7))

    def test_event_type_dictionary_and_mappings(self, duck_conn):
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        types = {r["event_type"] for r in out}
        assert types <= EVENT_TYPE_DICT, types
        # source values must be remapped, never passed through raw
        assert "penalty" not in types
        assert "second_yellow_card" not in types
        assert "penalty_goal" in types
        assert "second_yellow" in types
        assert "penalty_missed" in types  # WhoScored here; also FBref since #447

    def test_minute_added_and_period_parsing(self, duck_conn):
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        m1 = _match_rows(out, "M1")
        stoppage_1h = next(r for r in m1 if r["event_type"] == "yellow_card"
                           and r["player_id"] == "p8")
        assert (stoppage_1h["minute"], stoppage_1h["minute_added"],
                stoppage_1h["period"]) == (45, 2, "1H")
        stoppage_2h = next(r for r in m1 if r["event_seq"] == 8)
        assert (stoppage_2h["minute"], stoppage_2h["minute_added"],
                stoppage_2h["period"]) == (90, 4, "2H")
        # WS 0-based cumulative minute: FirstHalf 48 → +1 = 49 → 45+4 (#521)
        ws_yellow = next(r for r in _match_rows(out, "M2")
                         if r["event_type"] == "yellow_card")
        assert (ws_yellow["minute"], ws_yellow["minute_added"],
                ws_yellow["period"]) == (45, 4, "1H")
        plain = next(r for r in m1 if r["event_seq"] == 1)
        assert (plain["minute"], plain["minute_added"]) == (10, None)

    def test_whoscored_minute_plus_one_normalisation(self, duck_conn):
        """#521: WhoScored (Opta) minute is 0-based cumulative within the half;
        FBref is 1-based display. The WS branch must add +1 BEFORE the
        period-aware base/stoppage clamp so both sources share one scale.
        Covers the edge cases the issue calls out: 0th minute (kickoff),
        the 45'/90' joints, and stoppage just past each joint.

        A bridgeless game_id=3 (no schedule/xref rows) survives the ws_only
        gate under 'whoscored_raw_3' — minute math is independent of bridging.
        """
        _seed_corpus(duck_conn)
        duck_conn.execute(
            f"""
            INSERT INTO silver_whoscored_events_spadl VALUES
              ('3', 'FirstHalf',   0, 0, 'Goal', '[]', '3001', NULL,
               'Brighton', '{_LG}', '2425', {_TS}),
              ('3', 'FirstHalf',  44, 0, 'Goal', '[]', '3002', NULL,
               'Brighton', '{_LG}', '2425', {_TS}),
              ('3', 'FirstHalf',  45, 0, 'Goal', '[]', '3003', NULL,
               'Brighton', '{_LG}', '2425', {_TS}),
              ('3', 'SecondHalf', 89, 0, 'Goal', '[]', '3004', NULL,
               'Brighton', '{_LG}', '2425', {_TS}),
              ('3', 'SecondHalf', 90, 0, 'Goal', '[]', '3005', NULL,
               'Brighton', '{_LG}', '2425', {_TS})
            """
        )
        out = _run_gold(duck_conn)
        m3 = _match_rows(out, "whoscored_raw_3")
        assert len(m3) == 5, m3
        assert all(r["event_source"] == "whoscored" for r in m3), m3
        assert [r["event_seq"] for r in m3] == [1, 2, 3, 4, 5]
        # raw 0/44/45/89/90 → +1 → 1/45/46/90/91 → base+stoppage
        seq = [(r["period"], r["minute"], r["minute_added"]) for r in m3]
        assert seq == [
            ("1H", 1, None),    # raw 0  → 1   kickoff / 0th minute
            ("1H", 45, None),   # raw 44 → 45  last regulation 1H minute
            ("1H", 45, 1),      # raw 45 → 46  first-half stoppage 45+1
            ("2H", 90, None),   # raw 89 → 90  90' regulation
            ("2H", 90, 1),      # raw 90 → 91  second-half stoppage 90+1
        ], seq

    def test_running_score_and_own_goal_credit(self, duck_conn):
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        m1 = _match_rows(out, "M1")
        scores = [(r["score_home_after"], r["score_away_after"]) for r in m1]
        # 10' goal H → 1:0; 30' pen A → 1:1; 45+2 card → 1:1;
        # 55' own_goal credited H → 2:1; 60' sub / 70' & 80' cards → 2:1;
        # 90+4 goal A → 2:2
        assert scores == [(1, 0), (1, 1), (1, 1), (2, 1),
                          (2, 1), (2, 1), (2, 1), (2, 2)], scores
        og = next(r for r in m1 if r["event_type"] == "own_goal")
        assert og["team_id"] == "liverpool"   # credited team
        assert og["player_id"] == "p3"        # actual striker (opposite team)
        assert og["related_player_id"] is None

    def test_score_carried_on_non_goal_events(self, duck_conn):
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        for r in out:
            assert r["score_home_after"] is not None, r
            assert r["score_away_after"] is not None, r

    def test_ws_fallback_exclusivity(self, duck_conn):
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        sources_by_match = {}
        for r in out:
            sources_by_match.setdefault(r["match_id"], set()).add(r["event_source"])
        assert sources_by_match["M1"] == {"fbref"}
        assert sources_by_match["M2"] == {"whoscored"}
        for match_id, sources in sources_by_match.items():
            assert len(sources) == 1, (match_id, sources)

    def test_substitution_semantics(self, duck_conn):
        """player_id = player going OFF (main actor), related = coming ON."""
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        fb_sub = next(r for r in _match_rows(out, "M1")
                      if r["event_type"] == "substitution")
        assert fb_sub["player_id"] == "p5"           # FBref secondary = OFF
        assert fb_sub["related_player_id"] == "p4"   # FBref player = ON
        ws_subs = [r for r in _match_rows(out, "M2")
                   if r["event_type"] == "substitution"]
        assert len(ws_subs) == 1, ws_subs  # On row must not double-count
        assert ws_subs[0]["player_id"] == "c2007"
        assert ws_subs[0]["related_player_id"] == "c2008"

    def test_ws_penalty_and_own_goal_flip(self, duck_conn):
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        m2 = _match_rows(out, "M2")
        pen_goal = next(r for r in m2 if r["event_type"] == "penalty_goal")
        assert pen_goal["player_id"] == "c2003"
        pen_miss = next(r for r in m2 if r["event_type"] == "penalty_missed")
        assert pen_miss["player_id"] == "c2004"
        assert (pen_miss["score_home_after"], pen_miss["score_away_after"]) == (1, 1)
        og = next(r for r in m2 if r["event_type"] == "own_goal")
        assert og["team_id"] == "chelsea"      # credit flipped off Fulham
        assert og["player_id"] == "c2005"      # Fulham striker
        assert (og["score_home_after"], og["score_away_after"]) == (2, 1)
        scores = [(r["score_home_after"], r["score_away_after"]) for r in m2]
        assert scores == [(1, 0), (1, 0), (1, 1), (1, 1), (1, 1), (2, 1)], scores

    def test_fbref_penalty_missed_does_not_increment_score(self, duck_conn):
        """#447: a missed penalty from FBref maps to 'penalty_missed' and must
        NOT increment the running score. Before the scraper fix FBref emitted
        'penalty' for both scored and missed penalties → gold counted misses as
        penalty_goal and inflated score_home/away_after."""
        _seed_corpus(duck_conn)
        # FBref-only match M7: a goal (→ 1:0) then a missed penalty (→ stays 1:0).
        duck_conn.execute(
            f"""
            INSERT INTO silver_fbref_match_events VALUES
              ('M7', '20', 'goal',           'PA', 'fb_pa', 'Liverpool', 'home',
               NULL, NULL, {_TS}, '{_LG}', '2425'),
              ('M7', '40', 'penalty_missed', 'PB', 'fb_pb', 'Liverpool', 'home',
               NULL, NULL, {_TS}, '{_LG}', '2425')
            """
        )
        duck_conn.execute(
            f"""INSERT INTO silver_fbref_match_enriched VALUES
                ('M7', '{_LG}', 'Liverpool', 'Arsenal', DATE '2024-08-17')"""
        )
        out = _run_gold(duck_conn)
        m7 = _match_rows(out, "M7")
        assert [r["event_type"] for r in m7] == ["goal", "penalty_missed"], m7
        assert all(r["event_source"] == "fbref" for r in m7), m7
        goal_row, miss_row = m7[0], m7[1]
        assert (goal_row["score_home_after"], goal_row["score_away_after"]) == (1, 0)
        # the miss carries the score forward unchanged — NOT 2:0
        assert (miss_row["score_home_after"], miss_row["score_away_after"]) == (1, 0)

    def test_fbref_shootout_is_separate_period_and_never_increments_score(self, duck_conn):
        """#901: empty-minute FBref shootout kicks belong to SO, not the
        regulation score. Raw FBref lacks success/miss outcome, so the public
        event type is the honest neutral attempt value."""
        _seed_corpus(duck_conn)
        duck_conn.execute(
            f"""
            INSERT INTO silver_fbref_match_events VALUES
              ('MSO', '30', 'goal', 'Scorer', 'fb_s', 'Liverpool', 'home',
               NULL, NULL, {_TS}, '{_LG}', '2425'),
              ('MSO', '', 'penalty', 'Kicker', 'fb_k', 'Liverpool', 'home',
               NULL, NULL, {_TS}, '{_LG}', '2425')
            """
        )
        duck_conn.execute(
            f"""INSERT INTO silver_fbref_match_enriched VALUES
                ('MSO', '{_LG}', 'Liverpool', 'Arsenal', DATE '2024-08-18')"""
        )
        rows = _match_rows(_run_gold(duck_conn), "MSO")
        assert [(row["period"], row["event_type"]) for row in rows] == [
            ("1H", "goal"),
            ("SO", "penalty_shootout_attempt"),
        ]
        assert (rows[-1]["score_home_after"], rows[-1]["score_away_after"]) == (1, 0)

    def test_goal_assist_related(self, duck_conn):
        _seed_corpus(duck_conn)
        out = _run_gold(duck_conn)
        fb_goal = next(r for r in _match_rows(out, "M1") if r["event_seq"] == 1)
        assert fb_goal["related_player_id"] == "p2"
        ws_goal = next(r for r in _match_rows(out, "M2") if r["event_seq"] == 1)
        assert ws_goal["related_player_id"] == "c2002"
        for r in out:
            if r["event_type"] in {"yellow_card", "second_yellow", "red_card"}:
                assert r["related_player_id"] is None, r

    def test_determinism_and_pk_uniqueness(self, duck_conn):
        _seed_corpus(duck_conn)
        first = _run_gold(duck_conn)
        second = _run_gold(duck_conn)
        assert first == second
        pks = [(r["match_id"], r["event_seq"]) for r in first]
        assert len(pks) == len(set(pks))


class TestSeasonScopedBridgeAndIdentityGate:
    """#459: (1) ws_match_bridge must be season-scoped so a historical FBref
    name variant doesn't fan the bridge out and duplicate a WS match under
    'whoscored_raw_<game_id>'; (2) the ws_only gate must also key on the
    physical match identity (league, season, date, canonical teams) so an
    UNBRIDGED WS twin of an FBref-covered match cannot double-enter.
    """

    def test_variant_fanout_does_not_duplicate_bridged_ws_match(self, duck_conn):
        """WS-only match whose home club has a historical FBref spelling:
        every event must come out ONCE under the FBref hex id."""
        duck_conn.execute(
            f"""
            INSERT INTO silver_xref_team (source, source_id, canonical_id, league, season) VALUES
              ('fbref',     'Newcastle Utd',    'newcastle', '{_LG}', '2324'),
              ('fbref',     'Newcastle United', 'newcastle', '{_LG}', '2425'),
              ('fbref',     'Liverpool',        'liverpool', '{_LG}', '2425'),
              ('whoscored', 'Newcastle',        'newcastle', '{_LG}', '2425'),
              ('whoscored', 'Liverpool',        'liverpool', '{_LG}', '2425')
            """
        )
        duck_conn.execute(
            f"""
            INSERT INTO bronze_whoscored_schedule VALUES
              (3, TIMESTAMP '2024-08-20 19:00:00', 'Newcastle', 'Liverpool',
               '{_LG}', '2425', {_TS})
            """
        )
        duck_conn.execute(
            f"""
            INSERT INTO silver_fbref_match_enriched VALUES
              ('M3', '{_LG}', 'Newcastle United', 'Liverpool',
               DATE '2024-08-20')
            """
        )
        yellow_q = _ws_qualifiers("Yellow")
        duck_conn.execute(
            f"""
            INSERT INTO silver_whoscored_events_spadl VALUES
              ('3', 'FirstHalf', 10, 0, 'Goal', '[]', '3001', '3002',
               'Newcastle', '{_LG}', '2425', {_TS}),
              ('3', 'SecondHalf', 60, 0, 'Card', ?, '3003', NULL,
               'Liverpool', '{_LG}', '2425', {_TS})
            """,
            [yellow_q],
        )
        duck_conn.execute(
            f"""
            INSERT INTO silver_xref_player VALUES
              ('whoscored', '3001', 'c3001', '{_LG}', '2425'),
              ('whoscored', '3002', 'c3002', '{_LG}', '2425'),
              ('whoscored', '3003', 'c3003', '{_LG}', '2425')
            """
        )
        out = _run_gold(duck_conn)
        assert {r["match_id"] for r in out} == {"M3"}, out
        assert len(out) == 2, f"bridge fan-out duplicated the WS match: {out}"

    def test_same_season_variant_does_not_duplicate_ws_only_match(self, duck_conn):
        """#445: xref_team now legally carries TWO same-season FBref spellings
        per canonical (schedule short name + match-page full name). For a
        WS-only match the identity gate has no FBref twin to key on — the
        bridge itself must collapse the variant fan-out to one row per game."""
        duck_conn.execute(
            f"""
            INSERT INTO silver_xref_team (source, source_id, canonical_id, league, season) VALUES
              ('fbref',     'Wolves',                  'wolves',    '{_LG}', '2425'),
              ('fbref',     'Wolverhampton Wanderers', 'wolves',    '{_LG}', '2425'),
              ('fbref',     'Liverpool',               'liverpool', '{_LG}', '2425'),
              ('whoscored', 'Wolves',                  'wolves',    '{_LG}', '2425'),
              ('whoscored', 'Liverpool',               'liverpool', '{_LG}', '2425')
            """
        )
        duck_conn.execute(
            f"""
            INSERT INTO bronze_whoscored_schedule VALUES
              (6, TIMESTAMP '2024-08-25 19:00:00', 'Wolves', 'Liverpool',
               '{_LG}', '2425', {_TS})
            """
        )
        duck_conn.execute(
            f"""
            INSERT INTO silver_fbref_match_enriched VALUES
              ('M6', '{_LG}', 'Wolves', 'Liverpool', DATE '2024-08-25')
            """
        )
        yellow_q = _ws_qualifiers("Yellow")
        duck_conn.execute(
            f"""
            INSERT INTO silver_whoscored_events_spadl VALUES
              ('6', 'FirstHalf', 10, 0, 'Goal', '[]', '6001', '6002',
               'Wolves', '{_LG}', '2425', {_TS}),
              ('6', 'SecondHalf', 60, 0, 'Card', ?, '6003', NULL,
               'Liverpool', '{_LG}', '2425', {_TS})
            """,
            [yellow_q],
        )
        duck_conn.execute(
            f"""
            INSERT INTO silver_xref_player VALUES
              ('whoscored', '6001', 'c6001', '{_LG}', '2425'),
              ('whoscored', '6002', 'c6002', '{_LG}', '2425'),
              ('whoscored', '6003', 'c6003', '{_LG}', '2425')
            """
        )
        out = _run_gold(duck_conn)
        assert {r["match_id"] for r in out} == {"M6"}, out
        assert len(out) == 2, (
            f"same-season variant fan-out duplicated the WS-only match: {out}"
        )

    def test_unbridged_ws_twin_gated_by_identity(self, duck_conn):
        """TWO same-season FBref spellings fan the bridge out irreparably —
        the raw-id WS twin must be dropped by the identity gate because the
        physical match (league, season, date, teams) already has FBref
        events."""
        duck_conn.execute(
            f"""
            INSERT INTO silver_xref_team (source, source_id, canonical_id, league, season) VALUES
              ('fbref',     'Newcastle Utd',    'newcastle', '{_LG}', '2425'),
              ('fbref',     'Newcastle United', 'newcastle', '{_LG}', '2425'),
              ('fbref',     'Liverpool',        'liverpool', '{_LG}', '2425'),
              ('whoscored', 'Newcastle',        'newcastle', '{_LG}', '2425'),
              ('whoscored', 'Liverpool',        'liverpool', '{_LG}', '2425')
            """
        )
        duck_conn.execute(
            f"""
            INSERT INTO bronze_whoscored_schedule VALUES
              (4, TIMESTAMP '2024-09-10 19:00:00', 'Newcastle', 'Liverpool',
               '{_LG}', '2425', {_TS})
            """
        )
        duck_conn.execute(
            f"""
            INSERT INTO silver_fbref_match_enriched VALUES
              ('M4', '{_LG}', 'Newcastle United', 'Liverpool',
               DATE '2024-09-10')
            """
        )
        # FBref covers M4 — one goal.
        duck_conn.execute(
            f"""
            INSERT INTO silver_fbref_match_events VALUES
              ('M4', '12', 'goal', 'P1', 'fb_p1', 'Newcastle United', 'home',
               NULL, NULL, {_TS}, '{_LG}', '2425')
            """
        )
        # WS twin of the same physical match.
        duck_conn.execute(
            f"""
            INSERT INTO silver_whoscored_events_spadl VALUES
              ('4', 'FirstHalf', 30, 0, 'Goal', '[]', '4001', NULL,
               'Newcastle', '{_LG}', '2425', {_TS})
            """
        )
        duck_conn.execute(
            f"""
            INSERT INTO silver_xref_player VALUES
              ('fbref',     'fb_p1', 'p1',    '{_LG}', '2425'),
              ('whoscored', '4001',  'c4001', '{_LG}', '2425')
            """
        )
        out = _run_gold(duck_conn)
        assert {r["match_id"] for r in out} == {"M4"}, out
        assert all(r["event_source"] == "fbref" for r in out), out
        assert len(out) == 1, f"raw-id WS twin slipped past the gate: {out}"

    def test_unbridgeable_ws_match_survives_gate(self, duck_conn):
        """A WS match whose identity is UNRESOLVABLE (no xref rows, no fme
        twin) must survive the gate exactly once under the raw id — the
        identity anti-join must not drop NULL-keyed rows."""
        duck_conn.execute(
            f"""
            INSERT INTO bronze_whoscored_schedule VALUES
              (5, TIMESTAMP '2024-09-15 19:00:00', 'Wigan', 'Bolton',
               '{_LG}', '2425', {_TS})
            """
        )
        duck_conn.execute(
            f"""
            INSERT INTO silver_whoscored_events_spadl VALUES
              ('5', 'FirstHalf', 20, 0, 'Goal', '[]', '5001', NULL,
               'Wigan', '{_LG}', '2425', {_TS})
            """
        )
        out = _run_gold(duck_conn)
        assert len(out) == 1, out
        assert out[0]["match_id"] == "whoscored_raw_5", out
