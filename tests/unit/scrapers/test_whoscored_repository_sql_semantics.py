"""#1474: WhoScored repository SQL executed on real rows (Trino SQL -> DuckDB)."""

from __future__ import annotations

from datetime import datetime, timedelta
from unittest.mock import MagicMock

import pytest

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

from scrapers.whoscored.parsers import PARSER_VERSION  # noqa: E402
from scrapers.whoscored.repository import WhoScoredRepository  # noqa: E402

LEAGUE = "ENG-League Two"
SEASON = "2526"
NOW = datetime.now()


def _connection():
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS iceberg")
    con.execute("CREATE SCHEMA iceberg.bronze")
    con.execute(
        """
        CREATE TABLE iceberg.bronze.whoscored_schedule_current (
            league VARCHAR, season VARCHAR, game_id BIGINT, game VARCHAR,
            date TIMESTAMP, status BIGINT, match_is_opta BOOLEAN,
            is_lineup_confirmed BOOLEAN, stage_id BIGINT,
            home_score BIGINT, away_score BIGINT, _ingested_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE iceberg.bronze.whoscored_match_ingest_manifest (
            league VARCHAR, season VARCHAR, game_id BIGINT, state VARCHAR,
            batch_id VARCHAR, raw_uri VARCHAR, payload_sha256 VARCHAR,
            parser_version VARCHAR, availability_version VARCHAR,
            retry_after TIMESTAMP, attempt_no BIGINT,
            fetched_at TIMESTAMP, completed_at TIMESTAMP, failure_code VARCHAR,
            error VARCHAR DEFAULT NULL,
            _ingested_at TIMESTAMP GENERATED ALWAYS AS (fetched_at),
            _batch_id VARCHAR GENERATED ALWAYS AS (batch_id)
        )
        """
    )
    return con


def _game(con, game_id, stage_id, days_ago, *, lineup=True):
    con.execute(
        "INSERT INTO iceberg.bronze.whoscored_schedule_current VALUES "
        "(?, ?, ?, ?, ?, 6, TRUE, ?, ?, 1, 0, ?)",
        [
            LEAGUE,
            SEASON,
            game_id,
            f"game {game_id}",
            NOW - timedelta(days=days_ago),
            lineup,
            stage_id,
            NOW,
        ],
    )


def _attempt(con, game_id, state, fetched_days_ago):
    fetched = NOW - timedelta(days=fetched_days_ago)
    con.execute(
        "INSERT INTO iceberg.bronze.whoscored_match_ingest_manifest VALUES "
        "(?, ?, ?, ?, ?, 's3://raw/x', 'sha', ?, NULL, NULL, 1, ?, ?, NULL, NULL)",
        [
            LEAGUE,
            SEASON,
            game_id,
            state,
            f"ws2-{game_id}-{state}-{fetched_days_ago}",
            PARSER_VERSION,
            fetched,
            fetched,
        ],
    )


def _repository(con):
    con.execute(
        """
        CREATE OR REPLACE VIEW iceberg.bronze.whoscored_match_ingest_latest AS
        SELECT * EXCLUDE (rn) FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY league, season, game_id ORDER BY fetched_at DESC
            ) AS rn
            FROM iceberg.bronze.whoscored_match_ingest_manifest
        ) WHERE rn = 1
        """
    )

    def execute_query(sql):
        sql = sql.replace("CURRENT_TIMESTAMP", f"TIMESTAMP '{NOW.isoformat(sep=' ')}'")
        rendered = sqlglot.transpile(sql, read="trino", write="duckdb")[0]
        return con.execute(rendered).fetchall()

    trino = MagicMock()
    trino.execute_query.side_effect = execute_query
    return WhoScoredRepository(writer=MagicMock(), trino=trino)


def _candidates(con, **kwargs):
    repository = _repository(con)
    return [
        candidate.game_id
        for candidate in repository.list_match_candidates(LEAGUE, SEASON, limit=300, **kwargs)
    ]


@pytest.mark.unit
def test_available_stage_offers_new_games_and_one_na_reprobe_after_72h():
    con = _connection()
    for game_id, days_ago in ((1, 10), (2, 9), (3, 8), (4, 7), (5, 6)):
        _game(con, game_id, 100, days_ago)
    _game(con, 6, 100, 1, lineup=False)
    _attempt(con, 1, "success", 9)
    # 2: never fetched.
    _attempt(con, 3, "not_available", 4)  # one NA, 4 days ago -> re-probe
    _attempt(con, 4, "not_available", 1)  # one NA, yesterday -> wait
    _attempt(con, 5, "not_available", 10)
    _attempt(con, 5, "not_available", 5)  # two NA -> final

    assert _candidates(con) == [3, 2]


@pytest.mark.unit
def test_unavailable_stage_reprobes_its_latest_game_every_30_days():
    con = _connection()
    # Stage 200: two NA with a lineup long ago -> unavailable, probe is due.
    _game(con, 10, 200, 50)
    _game(con, 11, 200, 60)
    for game_id in (10, 11):
        _attempt(con, game_id, "not_available", 45)
        _attempt(con, game_id, "not_available", 40)
    # Stage 300: unavailable, last verdict 5 days ago -> no probe yet.
    _game(con, 20, 300, 20)
    _game(con, 21, 300, 25)
    for game_id in (20, 21):
        _attempt(con, game_id, "not_available", 5)

    # The latest game of stage 200 is the probe even with two NA verdicts.
    assert _candidates(con) == [10]


@pytest.mark.unit
def test_unknown_stage_offers_only_its_latest_played_game():
    con = _connection()
    _game(con, 30, 400, 2)
    _game(con, 31, 400, 3)
    _game(con, 32, 400, 4)

    assert _candidates(con) == [30]


def _scope_views_sql():
    trino = MagicMock()
    trino.table_exists.return_value = True
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    repository._ensure_scope_schema(create_views=True)
    return [call.args[0] for call in trino._execute.call_args_list]


def _scope_bundle(con, batch_id, group, counts, completed_days_ago):
    import json

    completed = NOW - timedelta(days=completed_days_ago)
    con.execute(
        "INSERT INTO iceberg.bronze.whoscored_scope_ingest_manifest VALUES "
        "(?, ?, ?, ?, 'success', ?, ?, ?)",
        [LEAGUE, SEASON, group, batch_id, json.dumps(counts), completed, completed],
    )


@pytest.mark.unit
def test_stage_stats_stay_current_across_the_season_stages_split():
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS iceberg")
    con.execute("CREATE SCHEMA iceberg.bronze")
    con.execute(
        """
        CREATE TABLE iceberg.bronze.whoscored_scope_ingest_manifest (
            league VARCHAR, season VARCHAR, entity_group VARCHAR,
            batch_id VARCHAR, state VARCHAR, entity_counts_json VARCHAR,
            completed_at TIMESTAMP, _ingested_at TIMESTAMP
        )
        """
    )
    for table in ("whoscored_team_stage_stats", "whoscored_schedule"):
        con.execute(
            f"CREATE TABLE iceberg.bronze.{table} (league VARCHAR, "
            "season VARCHAR, entity_key VARCHAR, _scope_batch_id VARCHAR)"
        )
    for sql in _scope_views_sql():
        if (
            "whoscored_scope_ingest_latest_success AS" in sql
            or "whoscored_team_stage_stats_current AS" in sql
            or "whoscored_schedule_current AS" in sql
        ):
            con.execute(sqlglot.transpile(sql, read="trino", write="duckdb")[0])

    def rows(table):
        return sorted(
            row[0]
            for row in con.execute(
                f"SELECT _scope_batch_id FROM iceberg.bronze.{table}_current"
            ).fetchall()
        )

    def insert(table, batch_id):
        con.execute(
            f"INSERT INTO iceberg.bronze.{table} VALUES (?, ?, 'k', ?)",
            [LEAGUE, SEASON, batch_id],
        )

    # Pre-split season bundle published schedule and stage statistics.
    _scope_bundle(
        con,
        "wss2-old",
        "season",
        {"whoscored_schedule": 1, "whoscored_team_stage_stats": 1},
        10,
    )
    insert("whoscored_schedule", "wss2-old")
    insert("whoscored_team_stage_stats", "wss2-old")
    # First daily bundle after the split: schedule only.
    _scope_bundle(con, "wss2-daily", "season", {"whoscored_schedule": 1}, 1)
    insert("whoscored_schedule", "wss2-daily")

    assert rows("whoscored_schedule") == ["wss2-daily"]
    assert rows("whoscored_team_stage_stats") == ["wss2-old"]

    # The weekly stages bundle replaces the pre-split stage statistics.
    _scope_bundle(con, "wss2-stages", "stages", {"whoscored_team_stage_stats": 1}, 0)
    insert("whoscored_team_stage_stats", "wss2-stages")

    assert rows("whoscored_team_stage_stats") == ["wss2-stages"]
    assert rows("whoscored_schedule") == ["wss2-daily"]


@pytest.mark.unit
def test_stages_bundle_cannot_shrink_the_pre_split_stage_snapshot():
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],
        [('{"whoscored_schedule": 5, "whoscored_team_stage_stats": 3}',)],
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    with pytest.raises(ValueError, match="published snapshot cannot shrink"):
        repository.commit_scope_bundle(
            league=LEAGUE,
            season=SEASON,
            entity_group="stages",
            datasets={"whoscored_team_stage_stats": [{"entity_key": "a"}]},
            distinct_keys={"whoscored_team_stage_stats": "entity_key"},
            payload_sha256="a" * 64,
            raw_uris=["s3://raw/season.html.gz"],
        )

    previous_sql = trino.execute_query.call_args_list[1].args[0]
    assert "entity_group" not in previous_sql
    assert (
        "json_extract_scalar(entity_counts_json, '$.whoscored_team_stage_stats')"
        " IS NOT NULL"
    ) in previous_sql


@pytest.mark.unit
def test_history_plan_freeze_drops_matches_past_the_retry_ceiling():
    """#1476: the history work item freezes its plan without exhausted games."""
    from types import SimpleNamespace

    from dags.scripts import run_whoscored_backfill_item as backfill_item
    from dags.scripts import run_whoscored_scraper as runner
    from scrapers.whoscored.repository import DAILY_RETRYABLE_MAX_ATTEMPTS

    con = _connection()
    for game_id in (41, 42, 43):
        _game(con, game_id, 500, 20)
    fetched = NOW - timedelta(days=2)
    for game_id, attempt_no in ((41, DAILY_RETRYABLE_MAX_ATTEMPTS), (42, 3)):
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_match_ingest_manifest VALUES "
            "(?, ?, ?, 'retryable', ?, NULL, NULL, ?, NULL, NULL, ?, ?, ?, NULL, NULL)",
            [LEAGUE, SEASON, game_id, f"ws2-{game_id}", PARSER_VERSION,
             attempt_no, fetched, fetched],
        )
    _candidates(con)  # creates the *_latest view over the manifest

    def execute_query(sql):
        sql = sql.replace("CURRENT_TIMESTAMP", f"TIMESTAMP '{NOW.isoformat(sep=' ')}'")
        rendered = sqlglot.transpile(sql, read="trino", write="duckdb")[0]
        return con.execute(rendered).fetchall()

    trino = MagicMock()
    trino.execute_query.side_effect = execute_query
    service = SimpleNamespace(
        repository=WhoScoredRepository(writer=MagicMock(), trino=trino)
    )
    scope = runner.RunnerScope.parse(f"{LEAGUE}={SEASON}")

    assert backfill_item._filtered_candidates(service, {"selector": {}}, scope) == [
        42,
        43,
    ]
    # An explicit selector is a deliberate replay: no ceiling.
    explicit = {"selector": {"game_ids": [41, 42]}}
    assert backfill_item._filtered_candidates(service, explicit, scope) == [41, 42]


@pytest.mark.unit
def test_history_and_current_partition_at_exact_seven_days():
    con = _connection()
    _game(con, 99, 10, 30)
    _attempt(con, 99, "success", 29)
    _game(con, 1, 10, 7)
    _game(con, 2, 10, 7 + 1 / 86400)
    _game(con, 3, 10, 7 - 1 / 86400)
    assert set(_candidates(con, lane="current")) == {1, 3}
    assert _candidates(con, lane="history") == [2]
    assert set(_candidates(con)) == {1, 2, 3}


@pytest.mark.unit
def test_history_keeps_retry_after_cap_and_parser_success():
    con = _connection()
    _game(con, 99, 10, 30)
    _attempt(con, 99, "success", 29)
    for game in range(1, 5):
        _game(con, game, 10, 20)
    _attempt(con, 1, "success", 19)
    _attempt(con, 2, "retryable", 19)
    _attempt(con, 3, "retryable", 19)
    con.execute("UPDATE iceberg.bronze.whoscored_match_ingest_manifest "
                "SET retry_after = ? WHERE game_id=2", [NOW + timedelta(days=1)])
    con.execute("UPDATE iceberg.bronze.whoscored_match_ingest_manifest "
                "SET attempt_no=999 WHERE game_id=3")
    assert _candidates(con, lane="history") == [4]


@pytest.mark.unit
def test_history_unknown_stage_probes_second_game_at_once():
    con = _connection()
    _game(con, 1, 10, 20)
    _game(con, 2, 10, 10)
    assert _candidates(con, lane="history") == [2]
    _attempt(con, 2, "not_available", 1)
    # Old games do not change: history takes the second evidence game now,
    # never the first negative again; the daily lane keeps the stage cooldown.
    assert _candidates(con, lane="history") == [1]
    assert _candidates(con) == []
    _attempt(con, 1, "not_available", 0)
    assert _candidates(con, lane="history") == []


def _published_history_schedule(con, count):
    con.execute("""CREATE VIEW iceberg.bronze.whoscored_schedule AS
        SELECT *, 'published' AS _scope_batch_id FROM iceberg.bronze.whoscored_schedule_current""")
    con.execute("""CREATE TABLE iceberg.bronze.whoscored_scope_ingest_manifest (
        league VARCHAR, season VARCHAR, state VARCHAR, entity_counts_json VARCHAR,
        dataset_states_json VARCHAR, completed_at TIMESTAMP, _ingested_at TIMESTAMP, batch_id VARCHAR,
        entity_group VARCHAR DEFAULT 'season'
    )""")
    con.execute("""INSERT INTO iceberg.bronze.whoscored_scope_ingest_manifest
        (league, season, state, entity_counts_json, batch_id) VALUES (?, ?, 'success', ?, 'published')""",
        [LEAGUE, SEASON, '{"whoscored_schedule":' + str(count) + '}'])


def _history_repository(con):
    from unittest.mock import MagicMock

    _candidates(con)  # Create the latest-journal view.

    def execute(sql):
        sql = sql.replace("CURRENT_TIMESTAMP", f"TIMESTAMP '{NOW.isoformat(sep=' ')}'")
        return con.execute(sqlglot.transpile(sql, read="trino", write="duckdb")[0]).fetchall()

    trino = MagicMock()
    trino.execute_query.side_effect = execute
    repo = WhoScoredRepository(writer=MagicMock(), trino=trino)
    # Each call in these SQL tests reads immediately after a fixture mutation.
    repo.budget = MagicMock()
    repo.budget.snapshot.side_effect = lambda key, load: load()
    return repo


def test_coverage_takes_checked_stages_from_last_successful_schedule_only():
    con = _connection()
    try:
        _published_history_schedule(con, 0)
        insert = """INSERT INTO iceberg.bronze.whoscored_scope_ingest_manifest
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'season')"""
        for batch, state, counts, checked in (
            ("a", "success", '{"whoscored_schedule":0}', '[1]'),
            ("b", "success", '{"whoscored_schedule":0}', '[2]'),
            ("c", "retryable", '{"whoscored_schedule":0}', '[3]'),
            ("d", "success", '{"other":0}', '[4]'),
        ):
            con.execute(insert, [LEAGUE, SEASON, state, counts, '{"__checked_stage_ids__":' + checked + '}',
                                 NOW, NOW, batch])
        coverage = _history_repository(con).history_coverage()[(LEAGUE, SEASON)]
        assert coverage["checked_stage_ids"] == (2,)
        assert coverage["stage_ids"] == ()
    finally:
        con.close()


def test_history_unknown_stage_resolves_without_cooldown():
    from scrapers.whoscored.history_state import first_wave_ready

    con = _connection()
    _published_history_schedule(con, 2)
    _game(con, 1, 10, 60)
    _game(con, 2, 10, 50)
    _attempt(con, 2, "not_available", 1)
    repository = _history_repository(con)
    row = repository.history_coverage()[(LEAGUE, SEASON)]
    assert row["unknown_stages"] == 1
    assert not first_wave_ready([{"wave": 1, "coverage": row}])
    assert _candidates(con, lane="history") == [1]
    _attempt(con, 1, "not_available", 0)
    row = repository.history_coverage()[(LEAGUE, SEASON)]
    assert row["unknown_stages"] == 0
    assert row["closeable"] == 0
    assert first_wave_ready([{"wave": 1, "coverage": row}])
    assert _candidates(con, lane="history") == []
    # Once unavailable, the stage still re-probes its newest game monthly.
    con.execute("UPDATE iceberg.bronze.whoscored_match_ingest_manifest "
                "SET fetched_at = ?, completed_at = ?",
                [NOW - timedelta(days=31)] * 2)
    assert _candidates(con, lane="history") == [2]


def test_single_game_stage_is_resolved_by_one_negative():
    from scrapers.whoscored.history_state import first_wave_ready

    con = _connection()
    _published_history_schedule(con, 2)
    _game(con, 1, 10, 60)  # the stage's only played game, e.g. a play-off final
    _game(con, 2, 20, 50)
    _attempt(con, 2, "success", 40)
    assert _candidates(con, lane="history") == [1]
    _attempt(con, 1, "not_available", 1)
    row = _history_repository(con).history_coverage()[(LEAGUE, SEASON)]
    # A second negative game cannot exist, so the stage must not stay unknown.
    assert (row["closeable"], row["closed"], row["unknown_stages"]) == (1, 1, 0)
    assert first_wave_ready([{"wave": 1, "coverage": row}])
    assert _candidates(con, lane="history") == []
    assert _candidates(con) == []


def test_history_coverage_does_not_close_deferred_or_unknown_matches():
    con = _connection()
    _published_history_schedule(con, 5)
    _game(con, 99, 10, 30)
    _attempt(con, 99, "success", 0.5)
    _game(con, 1, 10, 20)
    _attempt(con, 1, "retryable", 1)
    con.execute("UPDATE iceberg.bronze.whoscored_match_ingest_manifest "
                "SET retry_after = ? WHERE game_id=1", [NOW + timedelta(days=1)])
    _game(con, 2, 20, 20, lineup=False)  # Played but no lineup: deferred, cannot block waves.
    _game(con, 5, 40, -10)  # A future-only stage cannot be probed yet.
    _game(con, 3, 30, 20)
    _game(con, 4, 30, 20)
    _attempt(con, 3, "not_available", 1)
    _attempt(con, 4, "not_available", 1)  # Two source verdicts: unavailable stage.
    repository = _history_repository(con)
    result = repository.history_coverage()[(LEAGUE, SEASON)]
    result["stage_ids"] = tuple(sorted(result["stage_ids"]))
    assert result == dict(schedule_ready=True, closeable=2, closed=1,
                      unknown_stages=0, closed_day=1, stage_ids=(10, 20, 30, 40),
                      checked_stage_ids=(), deferred_stages=1)


def test_history_profiles_do_not_refresh_old_valid_success():
    from scrapers.whoscored.domain import WhoScoredScope

    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS iceberg")
    con.execute("CREATE SCHEMA iceberg.bronze")
    con.execute("CREATE TABLE iceberg.bronze.whoscored_player_roster "
                "(league VARCHAR, season VARCHAR, player_id BIGINT)")
    from scrapers.whoscored.repository import PROFILE_MANIFEST_TABLE
    con.execute(f"CREATE TABLE iceberg.bronze.{PROFILE_MANIFEST_TABLE} ("
                "player_id BIGINT, state VARCHAR, completed_at TIMESTAMP, fetched_at TIMESTAMP, "
                "_ingested_at TIMESTAMP, _profile_batch_id VARCHAR, _batch_id VARCHAR, "
                "raw_uri VARCHAR, payload_sha256 VARCHAR, parser_version VARCHAR, "
                "retry_after TIMESTAMP, availability_version VARCHAR, failure_code VARCHAR, http_status BIGINT)")
    for player in (1, 2):
        con.execute("INSERT INTO iceberg.bronze.whoscored_player_roster VALUES (?, ?, ?)",
                    [LEAGUE, SEASON, player])
    con.execute(f"INSERT INTO iceberg.bronze.{PROFILE_MANIFEST_TABLE} VALUES "
                "(1, 'success', ?, ?, ?, 'wspr2-test', 'x', 's3://raw/x', 'sha', ?, "
                "NULL, NULL, NULL, NULL)", [NOW - timedelta(days=400)] * 3 + [PARSER_VERSION])
    for once, expected in ((False, [2, 1]), (True, [2])):
        query = WhoScoredRepository._profile_candidate_query(
            catalog="iceberg", schema="bronze", scopes=[WhoScoredScope(LEAGUE, SEASON, "split_year")],
            include_exact_count=False, limit=25, once=once,
        )
        rendered = sqlglot.transpile(query, read="trino", write="duckdb")[0]
        assert [r[0] for r in con.execute(rendered).fetchall()] == expected


def test_historical_preview_uses_old_window_without_replaying_success():
    con = _connection()
    _game(con, 1, 10, 20)
    _game(con, 2, 10, 20)
    _game(con, 3, 10, 1)
    for column, kind in (("has_preview", "BOOLEAN"), ("home_team", "VARCHAR"), ("away_team", "VARCHAR")):
        con.execute(f"ALTER TABLE iceberg.bronze.whoscored_schedule_current ADD COLUMN {column} {kind}")
    con.execute("UPDATE iceberg.bronze.whoscored_schedule_current SET has_preview=TRUE")
    con.execute("CREATE TABLE iceberg.bronze.whoscored_preview_ingest_latest ("
                "league VARCHAR, season VARCHAR, game_id BIGINT, state VARCHAR, parser_version VARCHAR, "
                "availability_version VARCHAR, fetched_at TIMESTAMP, retry_after TIMESTAMP, attempt_no BIGINT)")
    con.execute("INSERT INTO iceberg.bronze.whoscored_preview_ingest_latest VALUES "
                "(?, ?, 2, 'success', ?, NULL, ?, NULL, 1)", [LEAGUE, SEASON, PARSER_VERSION, NOW])
    repository = _history_repository(con)
    assert [r["game_id"] for r in repository.list_preview_candidates(LEAGUE, SEASON)] == [3]
    assert [r["game_id"] for r in repository.list_preview_candidates(
        LEAGUE, SEASON, historical=True, limit=25)] == [1]


@pytest.mark.parametrize("age", [20, 31])
def test_unprobeable_stage_allows_next_wave_and_becomes_probeable_after_lineup(age):
    from scrapers.whoscored.history_state import first_wave_ready

    con = _connection()
    _published_history_schedule(con, 2)
    _game(con, 1, 10, 20)
    _attempt(con, 1, "success", 1)
    _game(con, 2, 20, age, lineup=False)
    repository = _history_repository(con)
    row = repository.history_coverage()[(LEAGUE, SEASON)]
    assert first_wave_ready([{"wave": 1, "coverage": row}]) is True
    assert row["deferred_stages"] == int(age < 30)
    assert _candidates(con, lane="history") == []
    con.execute("UPDATE iceberg.bronze.whoscored_schedule_current "
                "SET is_lineup_confirmed=TRUE WHERE game_id=2")
    row = repository.history_coverage()[(LEAGUE, SEASON)]
    assert first_wave_ready([{"wave": 1, "coverage": row}]) is False
    assert row["deferred_stages"] == 0
    assert _candidates(con, lane="history") == [2]


@pytest.mark.parametrize("lineup", [False, None])
@pytest.mark.parametrize("age, deferred", [(6, 0), (7, 0), (7.001, 1), (29.999, 1), (30, 0), (31, 0)])
def test_history_deferred_age_window_preserves_coverage(lineup, age, deferred):
    con = _connection()
    try:
        _published_history_schedule(con, 4)
        _game(con, 1, 10, 40)
        _attempt(con, 1, "success", 0.5)
        _game(con, 2, 10, age, lineup=lineup)
        _game(con, 3, 20, 40)  # Unknown stage must remain debt.
        _game(con, 4, 10, 60, lineup=False)
        repository = _history_repository(con)
        row = repository.history_coverage()[(LEAGUE, SEASON)]
        assert row["deferred_stages"] == deferred
        assert (row["closeable"], row["closed"], row["unknown_stages"], row["closed_day"]) == (2, 1, 1, 1)
        # An expired game in the same stage must not hide a younger deferred one.
        _game(con, 5, 10, 10, lineup=lineup)
        row = repository.history_coverage()[(LEAGUE, SEASON)]
        assert row["deferred_stages"] == 1
        assert (row["closeable"], row["closed"], row["unknown_stages"], row["closed_day"]) == (2, 1, 1, 1)
    finally:
        con.close()


@pytest.mark.unit
def test_previous_parser_success_is_a_cache_replay_candidate_in_both_lanes():
    """#1483: a v8 success is due again under v9 and marked as a raw replay."""

    con = _connection()
    _game(con, 99, 10, 30)
    _attempt(con, 99, "success", 29)
    _game(con, 1, 10, 30)
    _attempt(con, 1, "success", 29)
    _game(con, 2, 10, 2)
    _attempt(con, 2, "success", 1)
    con.execute(
        "UPDATE iceberg.bronze.whoscored_match_ingest_manifest "
        "SET parser_version = 'whoscored-parser-v8' WHERE game_id IN (1, 2)"
    )
    _game(con, 3, 10, 30)

    assert _candidates(con, lane="history") == [3, 1]
    assert _candidates(con, lane="current") == [2]
    replay = {
        candidate.game_id: candidate.parser_replay
        for candidate in _repository(con).list_match_candidates(
            LEAGUE, SEASON, limit=300
        )
    }
    assert replay == {1: True, 2: True, 3: False}


@pytest.mark.unit
@pytest.mark.parametrize("lane", [None, "current", "history"])
def test_truncated_retry_is_offered_once_due_and_terminal_truncated_never(lane):
    # #1484: retryable/truncated rides the ordinary retryable branch and
    # carries its failure_code; terminal/truncated leaves every lane.
    con = _connection()
    days_ago = 10 if lane == "history" else 1
    for game_id in (1, 2, 3, 4):
        _game(con, game_id, 100, days_ago)
    _attempt(con, 1, "success", 0)
    fetched = NOW - timedelta(hours=12)
    for game_id, state, retry_after in (
        (2, "retryable", NOW - timedelta(hours=1)),
        (3, "terminal", None),
        (4, "retryable", NOW + timedelta(hours=1)),
    ):
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_match_ingest_manifest VALUES "
            "(?, ?, ?, ?, ?, 's3://raw/x', 'sha', ?, NULL, ?, 2, ?, ?, 'truncated', NULL)",
            [LEAGUE, SEASON, game_id, state, f"ws2-{game_id}-{state}",
             PARSER_VERSION, retry_after, fetched, fetched],
        )
    kwargs = {"lane": lane} if lane else {}
    assert _candidates(con, **kwargs) == [2]

    trino = MagicMock()
    trino.execute_query.side_effect = lambda sql: con.execute(
        sqlglot.transpile(
            sql.replace("CURRENT_TIMESTAMP", f"TIMESTAMP '{NOW.isoformat(sep=' ')}'"),
            read="trino",
            write="duckdb",
        )[0]
    ).fetchall()
    (candidate,) = WhoScoredRepository(
        writer=MagicMock(), trino=trino
    ).list_match_candidates(LEAGUE, SEASON, **kwargs)
    assert candidate.attempt_no == 3
    assert candidate.previous_failure_code == "truncated"


@pytest.mark.unit
def test_history_plan_freeze_drops_terminal_truncation_but_replay_refetches_it():
    """#1484: terminal/truncated leaves the frozen plan; an explicit replay
    still sees its failure_code, so the service fetches past the raw cache."""
    from types import SimpleNamespace

    from dags.scripts import run_whoscored_backfill_item as backfill_item
    from dags.scripts import run_whoscored_scraper as runner

    con = _connection()
    for game_id in (51, 52, 53):
        _game(con, game_id, 500, 20)
    fetched = NOW - timedelta(days=2)
    for game_id, failure_code in ((51, "truncated"), (52, "http")):
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_match_ingest_manifest VALUES "
            "(?, ?, ?, 'terminal', ?, 's3://raw/x', 'sha', ?, NULL, NULL, 3, ?, ?, ?, NULL)",
            [LEAGUE, SEASON, game_id, f"ws2-{game_id}", PARSER_VERSION,
             fetched, fetched, failure_code],
        )
    _candidates(con)  # creates the *_latest view over the manifest

    def execute_query(sql):
        sql = sql.replace("CURRENT_TIMESTAMP", f"TIMESTAMP '{NOW.isoformat(sep=' ')}'")
        rendered = sqlglot.transpile(sql, read="trino", write="duckdb")[0]
        return con.execute(rendered).fetchall()

    trino = MagicMock()
    trino.execute_query.side_effect = execute_query
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    service = SimpleNamespace(repository=repository)
    scope = runner.RunnerScope.parse(f"{LEAGUE}={SEASON}")

    assert backfill_item._filtered_candidates(service, {"selector": {}}, scope) == [
        52,
        53,
    ]
    (replay,) = repository.list_match_candidates(
        LEAGUE, SEASON, match_ids=[51], include_success=True
    )
    assert replay.previous_failure_code == "truncated"
    assert replay.attempt_no == 1


@pytest.mark.unit
def test_previous_parser_success_with_raw_stays_covered_legacy_does_not():
    """#1483 round 2: a v8 success is a reparse candidate, not a coverage gap."""

    con = _connection()
    _published_history_schedule(con, 3)
    for game_id in (1, 2, 3):
        _game(con, game_id, 10, 20)
        _attempt(con, game_id, "success", 19)
    con.execute("UPDATE iceberg.bronze.whoscored_match_ingest_manifest "
                "SET parser_version = 'whoscored-parser-v8' WHERE game_id = 2")
    con.execute("UPDATE iceberg.bronze.whoscored_match_ingest_manifest "
                "SET parser_version = 'legacy-v1', batch_id = 'legacy-3', raw_uri = NULL "
                "WHERE game_id = 3")
    repository = _history_repository(con)

    result = repository.history_coverage()[(LEAGUE, SEASON)]

    assert (result["closeable"], result["closed"]) == (3, 2)
    assert {c.game_id for c in repository.list_match_candidates(
        LEAGUE, SEASON, limit=300, lane="history")} == {2, 3}


@pytest.mark.unit
def test_profile_parser_replays_are_latest_raw_backed_attempts_of_another_parser():
    con = _connection()
    con.execute(
        "CREATE TABLE iceberg.bronze.whoscored_profile_ingest_manifest ("
        "player_id BIGINT, state VARCHAR, raw_uri VARCHAR, parser_version VARCHAR, "
        "fetched_at TIMESTAMP, _ingested_at TIMESTAMP, _batch_id VARCHAR)"
    )
    old = NOW - timedelta(days=120)
    for player_id, state, raw_uri, version in (
        (1, "success", "s3://raw/1", "whoscored-parser-v8"),
        (2, "success", "s3://raw/2", PARSER_VERSION),
        (3, "success", None, "legacy-v1"),
        (4, "not_available", None, "whoscored-parser-v8"),
        (5, "parse_failed", "s3://raw/5", "whoscored-parser-v8"),
    ):
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_profile_ingest_manifest "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            [player_id, state, raw_uri, version, old, old, f"b{player_id}"],
        )
    repository = _history_repository(con)
    repository.trino.table_exists.return_value = True

    assert repository.list_profile_parser_replays([1, 2, 3, 4, 5, 6]) == {1, 5}


def test_history_coverage_only_counts_visible_schedule_rows_and_scans_each_input_once():
    con = _connection()
    try:
        _published_history_schedule(con, 2)
        for game in (1, 2, 3):
            _game(con, game, game, 15)
        con.execute("""CREATE OR REPLACE VIEW iceberg.bronze.whoscored_schedule AS
            SELECT *, CASE WHEN game_id=2 THEN 'orphan' WHEN game_id=3 THEN NULL
                           ELSE 'published' END AS _scope_batch_id
            FROM iceberg.bronze.whoscored_schedule_current""")
        repository = _history_repository(con)
        summary = repository.history_coverage()[(LEAGUE, SEASON)]
        assert (summary["stage_ids"], summary["closeable"]) == ((1,), 1)
        sql = repository.trino.execute_query.call_args.args[0]
        tables = [t.name for t in sqlglot.parse_one(sql, read="trino").find_all(sqlglot.exp.Table) if t.db]
        assert sorted(tables) == ["whoscored_match_ingest_manifest", "whoscored_schedule",
                                  "whoscored_scope_ingest_manifest"]
    finally:
        con.close()


@pytest.mark.parametrize(
    ("states", "expected"),
    [
        (None, ()),
        ("{}", ()),
        ('{"__checked_stage_ids__":null}', ()),
        ("broken historic payload", ()),
        ('{"__checked_stage_ids__":[null,4,"5",false]}', (4, 5)),
        ('{"__checked_stage_ids__":"42"}', ()),
    ],
)
def test_history_checked_stages_require_positive_evidence(states, expected):
    con = _connection()
    try:
        _published_history_schedule(con, 0)
        con.execute(
            "UPDATE iceberg.bronze.whoscored_scope_ingest_manifest SET dataset_states_json = ?",
            [states],
        )
        row = _history_repository(con).history_coverage()[(LEAGUE, SEASON)]
        assert row["checked_stage_ids"] == expected
    finally:
        con.close()


@pytest.mark.unit
def test_cleanup_legacy_scope_matches_preserves_all_current_views_and_unreplaced_previews(
    monkeypatch, tmp_path
):
    """#1482: real SQL over match + preview schemas keeps *_current bit-identical."""
    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path / "locks"))
    con = _connection()
    try:
        con.execute(
            """
            CREATE TABLE iceberg.bronze.whoscored_preview_ingest_manifest (
                league VARCHAR, season VARCHAR, game_id BIGINT, state VARCHAR,
                batch_id VARCHAR, raw_uri VARCHAR, missing_players_count BIGINT,
                fetched_at TIMESTAMP, completed_at TIMESTAMP,
                _ingested_at TIMESTAMP, _batch_id VARCHAR
            )
            """
        )
        con.execute(
            """
            CREATE TABLE iceberg.bronze.whoscored_matches (
                league VARCHAR, season VARCHAR, game_id BIGINT,
                _game_batch_id VARCHAR
            )
            """
        )
        # Note: whoscored_events and whoscored_lineups use _game_batch_id;
        # whoscored_missing_players uses _preview_batch_id and has NO _game_batch_id!
        con.execute(
            """
            CREATE TABLE iceberg.bronze.whoscored_events (
                league VARCHAR, season VARCHAR, game_id BIGINT, event_id BIGINT,
                _game_batch_id VARCHAR
            )
            """
        )
        con.execute(
            """
            CREATE TABLE iceberg.bronze.whoscored_lineups (
                league VARCHAR, season VARCHAR, game_id BIGINT, player_id BIGINT,
                _game_batch_id VARCHAR
            )
            """
        )
        con.execute(
            """
            CREATE TABLE iceberg.bronze.whoscored_missing_players (
                league VARCHAR, season VARCHAR, game_id BIGINT, player_id BIGINT,
                _preview_batch_id VARCHAR
            )
            """
        )
        con.execute(
            """
            CREATE VIEW iceberg.bronze.whoscored_match_ingest_latest_success AS
            SELECT * EXCLUDE (_manifest_rank) FROM (
                SELECT m.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY league, season, game_id
                           ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                    batch_id DESC, _batch_id DESC
                       ) AS _manifest_rank
                FROM iceberg.bronze.whoscored_match_ingest_manifest m
                WHERE state = 'success'
                  AND batch_id LIKE 'ws2-%'
                  AND raw_uri IS NOT NULL
            ) WHERE _manifest_rank = 1
            """
        )
        con.execute(
            """
            CREATE VIEW iceberg.bronze.whoscored_preview_ingest_latest_success AS
            SELECT * EXCLUDE (_manifest_rank) FROM (
                SELECT m.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY league, season, game_id
                           ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                    batch_id DESC, _batch_id DESC
                       ) AS _manifest_rank
                FROM iceberg.bronze.whoscored_preview_ingest_manifest m
                WHERE state = 'success'
                  AND batch_id LIKE 'wsp2-%'
                  AND raw_uri IS NOT NULL
            ) WHERE _manifest_rank = 1
            """
        )
        for tbl in ("whoscored_events", "whoscored_lineups"):
            con.execute(
                f"""
                CREATE VIEW iceberg.bronze.{tbl}_current AS
                SELECT d.*
                FROM iceberg.bronze.{tbl} d
                JOIN iceberg.bronze.whoscored_match_ingest_latest_success m
                  ON m.league = d.league AND m.season = d.season
                 AND m.game_id = CAST(d.game_id AS BIGINT)
                 AND m.batch_id = d._game_batch_id
                UNION ALL
                SELECT d.*
                FROM iceberg.bronze.{tbl} d
                WHERE d._game_batch_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM iceberg.bronze.whoscored_match_ingest_latest_success m
                      WHERE m.league = d.league AND m.season = d.season
                        AND m.game_id = CAST(d.game_id AS BIGINT)
                  )
                """
            )
        con.execute(
            """
            CREATE VIEW iceberg.bronze.whoscored_missing_players_current AS
            SELECT d.*
            FROM iceberg.bronze.whoscored_missing_players d
            JOIN iceberg.bronze.whoscored_preview_ingest_latest_success m
              ON m.league = d.league AND m.season = d.season
             AND m.game_id = CAST(d.game_id AS BIGINT)
             AND m.batch_id = d._preview_batch_id
            UNION ALL
            SELECT d.*
            FROM iceberg.bronze.whoscored_missing_players d
            WHERE d._preview_batch_id IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM iceberg.bronze.whoscored_preview_ingest_latest_success m
                  WHERE m.league = d.league AND m.season = d.season
                    AND m.game_id = CAST(d.game_id AS BIGINT)
              )
            """
        )

        # Game 101: replaced in BOTH match (ws2-101) and preview (wsp2-101, count=1).
        _attempt(con, 101, "success", 2)
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_matches VALUES (?, ?, 101, ?)",
            [LEAGUE, SEASON, "ws2-101-success-2"],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_events VALUES "
            "(?, ?, 101, 1, NULL), (?, ?, 101, 2, ?)",
            [LEAGUE, SEASON, LEAGUE, SEASON, "ws2-101-success-2"],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_lineups VALUES "
            "(?, ?, 101, 10, NULL), (?, ?, 101, 11, ?)",
            [LEAGUE, SEASON, LEAGUE, SEASON, "ws2-101-success-2"],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_preview_ingest_manifest VALUES "
            "(?, ?, 101, 'success', 'wsp2-101', 's3://raw/p101', 1, ?, ?, ?, 'wsp2-101')",
            [LEAGUE, SEASON, NOW, NOW, NOW],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_missing_players VALUES "
            "(?, ?, 101, 901, NULL), (?, ?, 101, 902, 'wsp2-101')",
            [LEAGUE, SEASON, LEAGUE, SEASON],
        )

        # Game 102: replaced in match (ws2-102), NO V2 preview -> legacy missing_players is LIVE!
        _attempt(con, 102, "success", 2)
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_matches VALUES (?, ?, 102, ?)",
            [LEAGUE, SEASON, "ws2-102-success-2"],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_events VALUES "
            "(?, ?, 102, 1, NULL), (?, ?, 102, 2, ?)",
            [LEAGUE, SEASON, LEAGUE, SEASON, "ws2-102-success-2"],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_lineups VALUES "
            "(?, ?, 102, 20, NULL), (?, ?, 102, 21, ?)",
            [LEAGUE, SEASON, LEAGUE, SEASON, "ws2-102-success-2"],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_missing_players VALUES (?, ?, 102, 920, NULL)",
            [LEAGUE, SEASON],
        )

        # Game 103: zero-row V2 preview (wsp2-103, missing_players_count=0) supersedes legacy injury,
        # while match has NOT been replaced by V2 yet -> legacy events/lineups stay LIVE!
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_events VALUES (?, ?, 103, 1, NULL)",
            [LEAGUE, SEASON],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_lineups VALUES (?, ?, 103, 30, NULL)",
            [LEAGUE, SEASON],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_preview_ingest_manifest VALUES "
            "(?, ?, 103, 'success', 'wsp2-103', 's3://raw/p103', 0, ?, ?, ?, 'wsp2-103')",
            [LEAGUE, SEASON, NOW, NOW, NOW],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_missing_players VALUES (?, ?, 103, 930, NULL)",
            [LEAGUE, SEASON],
        )

        # Game 104: broken preview manifest claims missing_players_count=2 with 0 physical V2 rows -> fail closed!
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_preview_ingest_manifest VALUES "
            "(?, ?, 104, 'success', 'wsp2-104', 's3://raw/p104', 2, ?, ?, ?, 'wsp2-104')",
            [LEAGUE, SEASON, NOW, NOW, NOW],
        )
        con.execute(
            "INSERT INTO iceberg.bronze.whoscored_missing_players VALUES (?, ?, 104, 940, NULL)",
            [LEAGUE, SEASON],
        )

        def snapshot_current():
            return {
                view: sorted(
                    con.execute(f"SELECT * FROM iceberg.bronze.{view}").fetchall()
                )
                for view in (
                    "whoscored_events_current",
                    "whoscored_lineups_current",
                    "whoscored_missing_players_current",
                )
            }

        before_views = snapshot_current()
        # Sanity: game 102's legacy missing_players row IS visible in *_current!
        assert (LEAGUE, SEASON, 102, 920, None) in before_views[
            "whoscored_missing_players_current"
        ]

        def run_sql(sql):
            rendered = sqlglot.transpile(sql, read="trino", write="duckdb")[0]
            return con.execute(rendered).fetchall()

        trino = MagicMock()
        trino.table_exists.return_value = True
        trino.execute_query.side_effect = run_sql
        trino._execute.side_effect = run_sql
        repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

        assert repository.has_physical_legacy_rows(LEAGUE, SEASON) is True
        assert repository.has_physical_legacy_rows("OTHER", SEASON) is False

        dry = repository.cleanup_legacy_scope_matches(LEAGUE, SEASON, dry_run=True)
        assert dry["whoscored_events"]["replaceable"] == 2
        assert dry["whoscored_lineups"]["replaceable"] == 2
        assert dry["whoscored_missing_players"]["replaceable"] == 2

        summary = repository.cleanup_legacy_scope_matches(LEAGUE, SEASON)
        assert summary == {
            "whoscored_events": {
                "legacy_before": 3,
                "replaceable": 2,
                "deleted": 2,
                "legacy_after": 1,
                "v2_rows": 2,
            },
            "whoscored_lineups": {
                "legacy_before": 3,
                "replaceable": 2,
                "deleted": 2,
                "legacy_after": 1,
                "v2_rows": 2,
            },
            "whoscored_missing_players": {
                "legacy_before": 4,
                "replaceable": 2,
                "deleted": 2,
                "legacy_after": 2,
                "v2_rows": 1,
            },
        }
        # Every *_current view is 100% bit-identical before and after DELETE!
        assert snapshot_current() == before_views
    finally:
        con.close()


@pytest.mark.unit
def test_list_match_candidates_reselects_historical_fractional_event_id_parse_failed():
    con = _connection()
    try:
        for game_id in (91, 92):
            _game(con, game_id, 500, 20)
        fetched = NOW - timedelta(hours=1)
        for game_id, err in (
            (
                91,
                "content validator failed: events[75].id is not an exactly "
                "representable integer: 1988384934.1",
            ),
            (92, "content validator failed: unexpected HTML shell"),
        ):
            con.execute(
                "INSERT INTO iceberg.bronze.whoscored_match_ingest_manifest VALUES "
                "(?, ?, ?, 'parse_failed', ?, 's3://raw/x', 'sha', ?, "
                "'whoscored-match-availability-v2', NULL, 1, ?, ?, 'content_error', ?)",
                [
                    LEAGUE,
                    SEASON,
                    game_id,
                    f"ws2-{game_id}",
                    PARSER_VERSION,
                    fetched,
                    fetched,
                    err,
                ],
            )
        assert _candidates(con, lane="history") == [91]
    finally:
        con.close()
