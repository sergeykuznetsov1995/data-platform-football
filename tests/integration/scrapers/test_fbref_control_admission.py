"""Real PostgreSQL semantics for FBref publication admission ordering."""

from __future__ import annotations

import json
import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit

import pytest

from scrapers.fbref.control import CompetitionRegistryEntry, ControlStore, StateConflict
from scrapers.fbref.control.replay_effects import (
    normalize_replay_control_effects,
)
from scrapers.fbref.control.store import (
    _FRONTIER_SCOPE_CTE,
    _frontier_scope_cte_for_candidates,
)


pytestmark = pytest.mark.integration


def test_match_report_first_seen_retains_raw_proof_under_concurrent_replay(isolated_postgres_uri):
    store = ControlStore(isolated_postgres_uri)
    baseline = datetime(2026, 10, 7, 18, tzinfo=timezone.utc)

    def observe(offset, completed):
        store.record_match_report_observations(
            competition_id="9", season_id="2026-2027",
            fetched_at=baseline + timedelta(hours=offset), raw_key=f"raw/{offset}",
            records=[{"match_id": "12345678", "match_url": "https://fbref.com/en/matches/12345678/Test",
                      "completed": completed, "kickoff_at": baseline}],
        )
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(observe, offset, completed)
                   for offset, completed in [(3, True), (0, False), (2, True), (1, False)]]
        for future in futures:
            future.result()
    observe(5, False)
    observe(2, True)
    with store._transaction() as cursor:
        cursor.execute("SELECT * FROM fbref_control.match_report_observation")
        row = cursor.fetchone()
    assert row["first_seen_at"] == baseline
    assert row["first_seen_raw_key"] == "raw/0"
    assert row["first_completed_seen_at"] == baseline + timedelta(hours=2)
    assert row["first_completed_raw_key"] == "raw/2"
    assert row["last_seen_at"] == baseline + timedelta(hours=5)
    assert row["kickoff_at"] == baseline


def test_match_report_observation_rejects_naive_time_and_preserves_other_season(isolated_postgres_uri):
    store = ControlStore(isolated_postgres_uri)
    kwargs = dict(competition_id="9", season_id="2026-2027", raw_key="raw/test",
                  records=[{"match_id": "12345678", "match_url": "https://fbref.com/en/matches/12345678/Test",
                            "completed": True}])
    with pytest.raises(ValueError, match="timezone"):
        store.record_match_report_observations(**kwargs, fetched_at=datetime(2026, 10, 7))
    store.record_match_report_observations(**kwargs, fetched_at=datetime(2026, 10, 7, tzinfo=timezone.utc))
    kwargs["season_id"] = "2025-2026"
    store.record_match_report_observations(**kwargs, fetched_at=datetime(2025, 10, 7, tzinfo=timezone.utc))
    with store._transaction() as cursor:
        cursor.execute("SELECT count(*) AS n FROM fbref_control.match_report_observation")
        assert cursor.fetchone()["n"] == 2


@pytest.mark.parametrize(("delay", "status"), [
    (timedelta(hours=24), "on_time"),
    (timedelta(hours=24, seconds=1), "late"),
])
def test_daily_readiness_requires_scored_content(isolated_postgres_uri, delay, status):
    from scrapers.fbref.daily_report_reader import READINESS_SQL
    from tests.unit.scrapers.test_fbref_daily_report import ANCHOR, AS_OF, report, snapshot

    store = ControlStore(isolated_postgres_uri)
    stamp = ANCHOR
    preview_fetch = stamp - timedelta(hours=6)
    snapshot_id, run_id = str(uuid.uuid4()), str(uuid.uuid4())
    store.record_match_report_observations(
        competition_id="9", season_id="2026-2027", fetched_at=stamp, raw_key="raw/first",
        records=[{"match_id": "12345678", "match_url": "https://fbref.com/en/matches/12345678/Test", "completed": True}],
    )
    with store._transaction() as cursor:
        cursor.execute("INSERT INTO fbref_control.registry_snapshot(snapshot_id,successful,fetched_at) VALUES (%s,true,%s)", (snapshot_id,stamp))
        cursor.execute("""INSERT INTO fbref_control.competition_registry(
            competition_id,canonical_url,name,gender,classification,crawl_state,
            first_seen_at,last_seen_at,first_snapshot_id,last_snapshot_id)
            VALUES ('9','https://fbref.com/en/comps/9/history','Premier League','male','league:club','active',%s,%s,%s,%s)""", (stamp,stamp,snapshot_id,snapshot_id))
        cursor.execute("""INSERT INTO fbref_control.season_registry(
            competition_id,season_id,canonical_url,is_current,first_seen_at,last_seen_at,first_snapshot_id,last_snapshot_id)
            VALUES ('9','2026-2027','https://fbref.com/en/comps/9/2026-2027',true,%s,%s,%s,%s)""", (stamp,stamp,snapshot_id,snapshot_id))
        cursor.execute("""INSERT INTO fbref_control.page_frontier(target_id,page_kind,canonical_url,refresh_policy)
            VALUES ('fbref:match:12345678','match','https://fbref.com/en/matches/12345678/Test','current_completed_once')""")
        cursor.execute("INSERT INTO fbref_control.crawl_run(run_id,run_type,request_limit,byte_limit) VALUES (%s,'current',100,5000)", (run_id,))

        def fetch(content_hash, at):
            cursor.execute("""
                INSERT INTO fbref_control.fetch_attempt(
                    attempt_id,run_id,target_id,logical_refresh_id,attempt_number,claim_token,
                    lease_epoch,status,http_status,content_hash,finished_at)
                VALUES (%s,%s,'fbref:match:12345678',%s,1,%s,1,'succeeded',200,%s,%s)
            """, (str(uuid.uuid4()), run_id, str(uuid.uuid4()), str(uuid.uuid4()), content_hash, at))

        def complete(content_hash, dataset, at, marker=None):
            cursor.execute("""
                INSERT INTO fbref_control.dataset_manifest(
                    target_id,content_hash,parser_version,dataset,availability,parse_status,
                    persistence_status,validation_status,completed_at,error_message)
                VALUES ('fbref:match:12345678',%s,'v1',%s,'available',
                        'succeeded','succeeded','succeeded',%s,%s)
            """, (content_hash, dataset, at, marker))

        def check_report(expected_ready, expected_status):
            cursor.execute(READINESS_SQL.format(cutoff=AS_OF.isoformat()))
            payload, = cursor.fetchone().values()
            data = snapshot()
            data["readiness"] = json.loads(payload)
            result = report(data)
            match, = result["matches"]
            assert match["first_fetch_at"] == preview_fetch.isoformat()
            assert match["bronze_ready_at"] == (expected_ready.isoformat() if expected_ready else None)
            assert match["status"] == expected_status
            assert result["milestone_day_pass"] is (expected_status == "on_time")

        fetch("preview", preview_fetch)
        complete("preview", "__page__", stamp + timedelta(hours=1))
        complete("preview", "typed:__complete__", stamp + timedelta(hours=1))
        check_report(None, "late")
        fetch("preview", stamp + timedelta(hours=2))
        check_report(None, "late")

        # A scored page can qualify without lineup/event rows in a #2057 competition.
        fetch("scored", stamp + timedelta(hours=3))
        complete("scored", "typed:__complete__", stamp + timedelta(hours=4), "scored_match_requires_rows")
        check_report(None, "late")  # The generic completion still belongs to the preview.
        complete("scored", "__page__", stamp + delay)
        check_report(stamp + delay, status)


def test_postponed_kickoff_uses_latest_source_read_and_old_replay_cannot_undo_it(isolated_postgres_uri):
    store = ControlStore(isolated_postgres_uri)
    first = datetime(2026, 10, 7, 18, tzinfo=timezone.utc)
    def observe(read, kickoff):
        store.record_match_report_observations(
            competition_id="9", season_id="2026-2027", fetched_at=read, raw_key=read.isoformat(),
            records=[{"match_id": "12345678", "match_url": "https://fbref.com/en/matches/12345678/Test",
                      "completed": True, "kickoff_at": kickoff}],
        )
    observe(first, first)
    observe(first + timedelta(days=1), first + timedelta(days=1))
    observe(first, first)
    with store._transaction() as cursor:
        cursor.execute("SELECT * FROM fbref_control.match_report_observation")
        row = cursor.fetchone()
        assert row["first_seen_at"] == first
        assert row["kickoff_at"] == first + timedelta(days=1)
    observe(first + timedelta(days=1), first + timedelta(days=2))
    with store._transaction() as cursor:
        cursor.execute("SELECT kickoff_at FROM fbref_control.match_report_observation")
        assert cursor.fetchone()["kickoff_at"] is None
    observe(first + timedelta(days=2), first + timedelta(days=2))
    with store._transaction() as cursor:
        cursor.execute("SELECT kickoff_at FROM fbref_control.match_report_observation")
        assert cursor.fetchone()["kickoff_at"] == first + timedelta(days=2)
    observe(first + timedelta(days=3), None)
    observe(first + timedelta(days=2), first + timedelta(days=2))
    with store._transaction() as cursor:
        cursor.execute("SELECT kickoff_at,kickoff_observed_at FROM fbref_control.match_report_observation")
        row = cursor.fetchone()
        assert row["kickoff_at"] is None
        assert row["kickoff_observed_at"] == first + timedelta(days=3)


def test_reconcile_restores_assigned_incomplete_refetch_postgres(isolated_postgres_uri):
    store = ControlStore(isolated_postgres_uri)
    target_id = "fbref:match:1953-refetch-reconcile"
    refresh_id = str(uuid.uuid4())
    scheduled_at = datetime(2026, 10, 30, 1, 2, 3, tzinfo=timezone.utc)
    retry_after = datetime(2026, 10, 30, 4, 5, 6, tzinfo=timezone.utc)
    fetched_at = datetime(2026, 10, 1, tzinfo=timezone.utc)
    with store._transaction() as cursor:
        cursor.execute(
            """INSERT INTO fbref_control.page_frontier (
                target_id, source, page_kind, canonical_url, source_ids,
                refresh_policy, state, next_fetch_at, retry_after,
                last_error_class, last_error_message, last_content_hash,
                last_fetched_at
            ) VALUES (
                %s, 'fbref', 'match', %s, %s::jsonb, 'historical_once', 'retry',
                %s, %s, 'IncompleteMatchPageError', 'scored_match_incomplete',
                'incomplete-hash', %s
            )""",
            (
                target_id, f"https://fbref.com/en/matches/{target_id}",
                json.dumps({"competition_id": "68", "season_id": "2010"}),
                scheduled_at, retry_after, fetched_at,
            ),
        )
        cursor.execute(
            """INSERT INTO fbref_control.incomplete_match_refetch (
                target_id, attempts, logical_refresh_id, window_started_at
            ) VALUES (%s, 1, %s, %s)""",
            (target_id, refresh_id, datetime(2026, 10, 20, tzinfo=timezone.utc)),
        )

    def reconcile(at, metadata):
        snapshot = store.create_registry_snapshot(fetched_at=at, successful=True)
        return store.reconcile_competitions(
            snapshot,
            [CompetitionRegistryEntry(
                competition_id="68",
                canonical_url="https://fbref.com/en/comps/68/history/Seasons",
                name="Discontinued League", gender="male",
                classification="domestic_league", crawl_state="skipped",
                metadata=metadata,
            )],
        )

    first = reconcile(datetime(2026, 10, 29, 12, tzinfo=timezone.utc), {})
    assert first["frontier_scope_reopened"] == 0
    assert first["frontier_scope_closed"] == 1
    with store._transaction() as cursor:
        cursor.execute(
            "SELECT state FROM fbref_control.page_frontier WHERE target_id = %s",
            (target_id,),
        )
        assert cursor.fetchone()["state"] == "skipped"
        cursor.execute(
            "SELECT attempts, exhausted_at FROM fbref_control.incomplete_match_refetch "
            "WHERE target_id = %s",
            (target_id,),
        )
        refetch = cursor.fetchone()
        assert refetch["attempts"] == 1
        assert refetch["exhausted_at"] is None

    discontinued = {
        "current_scope_lifecycle": "discontinued",
        "current_scope_reason": "last_source_season_2010",
    }
    repaired = reconcile(
        datetime(2026, 10, 29, 12, 1, tzinfo=timezone.utc), discontinued,
    )
    assert repaired["frontier_scope_reopened"] == 1
    assert repaired["frontier_scope_closed"] == 0
    with store._transaction() as cursor:
        cursor.execute(
            "SELECT * FROM fbref_control.page_frontier WHERE target_id = %s",
            (target_id,),
        )
        before_frontier = dict(cursor.fetchone())
        cursor.execute(
            "SELECT * FROM fbref_control.incomplete_match_refetch WHERE target_id = %s",
            (target_id,),
        )
        before_refetch = dict(cursor.fetchone())
    assert before_frontier["state"] == "retry"
    assert before_frontier["next_fetch_at"] == scheduled_at
    assert before_frontier["retry_after"] == retry_after
    assert before_frontier["last_error_class"] == "IncompleteMatchPageError"
    assert before_frontier["last_error_message"] == "scored_match_incomplete"
    assert before_frontier["last_content_hash"] == "incomplete-hash"
    assert before_frontier["last_fetched_at"] == fetched_at
    assert before_refetch["attempts"] == 1
    assert before_refetch["exhausted_at"] is None

    again = reconcile(
        datetime(2026, 10, 29, 12, 2, tzinfo=timezone.utc), discontinued,
    )
    assert again["frontier_scope_reopened"] == 0
    assert again["frontier_scope_closed"] == 0
    with store._transaction() as cursor:
        cursor.execute(
            "SELECT * FROM fbref_control.page_frontier WHERE target_id = %s",
            (target_id,),
        )
        assert dict(cursor.fetchone()) == before_frontier
        cursor.execute(
            "SELECT * FROM fbref_control.incomplete_match_refetch WHERE target_id = %s",
            (target_id,),
        )
        assert dict(cursor.fetchone()) == before_refetch


def _postgres_uri() -> str:
    uri = os.getenv("FBREF_TEST_POSTGRES_URI", "").strip()
    if not uri and os.getenv("FBREF_TEST_POSTGRES_USE_AIRFLOW_DB") == "1":
        uri = os.getenv("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "").strip()
    if not uri:
        pytest.skip("FBREF_TEST_POSTGRES_URI is not configured")
    return uri.replace("postgresql+psycopg2://", "postgresql://", 1)


class _RollbackOnlyConnection:
    """Let ControlStore delimit calls without committing the test fixture."""

    def __init__(self, connection):
        self._connection = connection

    def cursor(self, *args, **kwargs):
        return self._connection.cursor(*args, **kwargs)

    def commit(self):
        pass

    def rollback(self):
        self._connection.rollback()

    def close(self):
        pass


@pytest.fixture
def isolated_postgres_uri():
    """Create a disposable migrated database for committed race tests."""

    psycopg2 = pytest.importorskip("psycopg2")
    from psycopg2 import sql

    source_dsn = _postgres_uri()
    database = f"fbref_race_{uuid.uuid4().hex}"
    admin = psycopg2.connect(source_dsn)
    admin.autocommit = True
    try:
        try:
            with admin.cursor() as cursor:
                cursor.execute(
                    sql.SQL("CREATE DATABASE {}").format(
                        sql.Identifier(database)
                    )
                )
        except psycopg2.errors.InsufficientPrivilege:
            pytest.skip("PostgreSQL role cannot create an isolated test database")
        parsed = urlsplit(source_dsn)
        isolated = urlunsplit(
            (
                parsed.scheme,
                parsed.netloc,
                f"/{database}",
                parsed.query,
                parsed.fragment,
            )
        )
        ControlStore(isolated).migrate()
        yield isolated
    finally:
        with admin.cursor() as cursor:
            cursor.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s AND pid <> pg_backend_pid()
                """,
                (database,),
            )
            cursor.execute(
                sql.SQL("DROP DATABASE IF EXISTS {}").format(
                    sql.Identifier(database)
                )
            )
        admin.close()


def test_acceptance_replay_control_transactions_are_disposable_and_equal(
    isolated_postgres_uri,
):
    store = ControlStore(isolated_postgres_uri)
    source_run_id = str(uuid.uuid4())
    sequential_run_id = str(uuid.uuid4())
    batch_run_id = str(uuid.uuid4())
    targets = []
    with store._transaction() as cursor:
        cursor.execute(
            """
            INSERT INTO fbref_control.crawl_run (
                run_id, run_type, status, request_limit, byte_limit,
                metadata, started_at, finished_at
            ) VALUES
                (%s, 'current', 'succeeded', 100, 52428800,
                 '{}'::jsonb, clock_timestamp(), clock_timestamp()),
                (%s, 'replay', 'running', 0, 0, %s::jsonb,
                 clock_timestamp(), NULL),
                (%s, 'replay', 'running', 0, 0, %s::jsonb,
                 clock_timestamp(), NULL)
            """,
            (
                source_run_id,
                sequential_run_id,
                json.dumps(
                    {
                        "acceptance_replay": True,
                        "acceptance_replay_source_run_id": source_run_id,
                        "acceptance_persistence_mode": "sequential",
                    }
                ),
                batch_run_id,
                json.dumps(
                    {
                        "acceptance_replay": True,
                        "acceptance_replay_source_run_id": source_run_id,
                        "acceptance_persistence_mode": "batch",
                    }
                ),
            ),
        )
        for ordinal in range(2):
            match_id = f"control-probe-{ordinal}"
            target_id = f"fbref:match:{match_id}"
            refresh_id = str(uuid.uuid4())
            attempt_id = str(uuid.uuid4())
            claim_token = str(uuid.uuid4())
            content_hash = f"{ordinal + 1:x}" * 64
            source_ids = {"match_id": match_id}
            cursor.execute(
                """
                INSERT INTO fbref_control.page_frontier (
                    target_id, source, page_kind, canonical_url, source_ids,
                    refresh_policy, state, lease_epoch, last_fetched_at,
                    last_http_status, last_content_hash
                ) VALUES (
                    %s, 'fbref', 'match', %s, %s::jsonb, 'daily', 'fetched',
                    1, clock_timestamp(), 200, %s
                )
                """,
                (
                    target_id,
                    f"https://fbref.test/matches/{match_id}",
                    json.dumps(source_ids),
                    content_hash,
                ),
            )
            cursor.execute(
                """
                INSERT INTO fbref_control.run_target (
                    run_id, target_id, logical_refresh_id, ordinal, status
                ) VALUES (%s, %s, %s, %s, 'succeeded')
                """,
                (source_run_id, target_id, refresh_id, ordinal),
            )
            cursor.execute(
                """
                INSERT INTO fbref_control.fetch_attempt (
                    attempt_id, run_id, target_id, logical_refresh_id,
                    attempt_number, claim_token, lease_epoch, status,
                    http_status, content_hash, raw_manifest_key, finished_at
                ) VALUES (
                    %s, %s, %s, %s, 1, %s, 1, 'succeeded', 200, %s,
                    %s, clock_timestamp()
                )
                """,
                (
                    attempt_id,
                    source_run_id,
                    target_id,
                    refresh_id,
                    claim_token,
                    content_hash,
                    f"raw://{refresh_id}",
                ),
            )
            cursor.execute(
                """
                INSERT INTO fbref_control.observation_processing (
                    logical_refresh_id, parser_version,
                    typed_parser_version, stateful_parser_version,
                    target_id, content_hash, status, generic_status,
                    typed_status, stateful_status, validation_status,
                    completed_at
                ) VALUES (
                    %s, 'generic-v1', 'typed-v1', 'stateful-v1', %s, %s,
                    'succeeded', 'succeeded', 'succeeded', 'skipped',
                    'succeeded', clock_timestamp()
                )
                """,
                (refresh_id, target_id, content_hash),
            )
            cursor.execute(
                """
                INSERT INTO fbref_control.dataset_manifest (
                    target_id, content_hash, parser_version, dataset,
                    availability, parse_status, persistence_status,
                    validation_status, row_count, completed_at
                ) VALUES (
                    %s, %s, 'typed-v1', 'typed:source_sentinel',
                    'available', 'succeeded', 'succeeded', 'succeeded', 1,
                    clock_timestamp()
                )
                """,
                (target_id, content_hash),
            )
            targets.append(
                {
                    "ordinal": ordinal,
                    "target_id": target_id,
                    "logical_refresh_id": refresh_id,
                    "page_kind": "match",
                    "source_ids": source_ids,
                    "canonical_url": f"https://fbref.test/matches/{match_id}",
                    "content_hash": content_hash,
                    "parser_version": "generic-v1",
                    "typed_parser_version": "typed-v1",
                    "stateful_parser_version": "stateful-v1",
                    "evidence_class": "full_match",
                }
            )

    def durable_snapshot():
        snapshot = {}
        with store._transaction() as cursor:
            for table in (
                "page_frontier",
                "run_target",
                "fetch_attempt",
                "observation_processing",
                "dataset_manifest",
            ):
                cursor.execute(
                    f"SELECT to_jsonb(source_row) AS value "
                    f"FROM fbref_control.{table} AS source_row "
                    "ORDER BY to_jsonb(source_row)::text"
                )
                snapshot[table] = [row["value"] for row in cursor.fetchall()]
        return snapshot

    def execute(replay_run_id, mode):
        with store.replay_control_transaction(
            replay_run_id=replay_run_id,
            source_run_id=source_run_id,
            mode=mode,
            targets=targets,
        ) as replay:
            for target in targets:
                with replay.guard_latest_content(
                    target["target_id"],
                    target["content_hash"],
                    target["logical_refresh_id"],
                ) as latest:
                    assert latest is True
                for dataset in (
                    "shot_events",
                    "match_events",
                    "lineups",
                    "match_team_stats",
                    "match_managers",
                    "match_officials",
                    "match_keeper_stats",
                    "match_player_stats",
                ):
                    replay.record_dataset_manifest(
                        target_id=target["target_id"],
                        content_hash=target["content_hash"],
                        parser_version="typed-v1",
                        dataset=f"typed:{dataset}",
                        availability="available",
                        parse_status="succeeded",
                        persistence_status="succeeded",
                        validation_status="succeeded",
                        row_count=1,
                    )
                replay.complete_observation_processing(
                    replay.observation_lease(target["logical_refresh_id"]),
                    typed_status="succeeded",
                    stateful_status="skipped",
                )
        return normalize_replay_control_effects(replay.effects)

    before = durable_snapshot()
    sequential = execute(sequential_run_id, "sequential")
    batch = execute(batch_run_id, "batch")

    def normalized_rows(evidence):
        return {
            "targets": [
                {
                    key: value
                    for key, value in item.items()
                    if key not in {
                        "replay_target_id",
                        "logical_refresh_id",
                    }
                }
                for item in evidence["targets"]
            ],
            "datasets": [
                {
                    key: value
                    for key, value in item.items()
                    if key != "replay_target_id"
                }
                for item in evidence["datasets"]
            ],
        }

    assert normalized_rows(sequential) == normalized_rows(batch)
    assert durable_snapshot() == before
    with store._transaction() as cursor:
        cursor.execute(
            """
            SELECT count(*) AS rows
            FROM fbref_control.page_frontier
            WHERE target_id LIKE 'fbref:acceptance-replay:%'
            """
        )
        assert int(cursor.fetchone()["rows"]) == 0


def test_current_matches_are_admitted_before_older_enrichment_backlog():
    psycopg2 = pytest.importorskip("psycopg2")
    dsn = _postgres_uri()
    connection = psycopg2.connect(
        dsn,
        application_name="fbref-admission-semantic-test",
        options="-c statement_timeout=10000",
    )
    suffix = uuid.uuid4().hex
    run_id = str(uuid.uuid4())
    snapshot_id = str(uuid.uuid4())
    male_competition = f"test-male-{suffix}"
    female_competition = f"test-female-{suffix}"
    unknown_competition = f"test-unknown-{suffix}"
    season_id = f"2026-{suffix}"
    index_target = f"fbref:test:index:{suffix}"
    match_targets = [
        f"fbref:test:match:{position}:{suffix}" for position in range(4)
    ]
    season_target = f"fbref:test:season:{suffix}"
    fresh_schedule_target = f"fbref:test:fresh-schedule:{suffix}"
    stats_target = f"fbref:test:season-stats:{suffix}"
    player_target = f"fbref:test:player:{suffix}"
    historical_target = f"fbref:test:historical-match:{suffix}"
    current_policy = f"semantic-current-{suffix}"

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.crawl_run (
                    run_id, run_type, status, request_limit, byte_limit
                ) VALUES (%s, 'current-semantic-test', 'running', 100, 52428800)
                """,
                (run_id,),
            )
            cursor.execute(
                """
                INSERT INTO fbref_control.registry_snapshot (
                    snapshot_id, run_id, successful, fetched_at
                ) VALUES (%s, %s, true, clock_timestamp())
                """,
                (snapshot_id, run_id),
            )
            for competition_id, gender in (
                (male_competition, "male"),
                (female_competition, "female"),
                (unknown_competition, "unknown"),
            ):
                cursor.execute(
                    """
                    INSERT INTO fbref_control.competition_registry (
                        competition_id, canonical_url, name, gender,
                        classification, crawl_state, first_seen_at,
                        last_seen_at, first_snapshot_id, last_snapshot_id
                    ) VALUES (
                        %s, %s, %s, %s, 'test', 'active',
                        clock_timestamp(), clock_timestamp(), %s, %s
                    )
                    """,
                    (
                        competition_id,
                        f"https://example.invalid/{competition_id}",
                        competition_id,
                        gender,
                        snapshot_id,
                        snapshot_id,
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.season_registry (
                        competition_id, season_id, canonical_url, label,
                        is_current, first_seen_at, last_seen_at,
                        first_snapshot_id, last_snapshot_id
                    ) VALUES (
                        %s, %s, %s, 'test', true,
                        clock_timestamp(), clock_timestamp(), %s, %s
                    )
                    """,
                    (
                        competition_id,
                        season_id,
                        f"https://example.invalid/{competition_id}/{season_id}",
                        snapshot_id,
                        snapshot_id,
                    ),
                )

            def insert_target(
                target_id,
                page_kind,
                source_ids,
                refresh_policy,
                created_at,
                priority=0,
            ):
                cursor.execute(
                    """
                    INSERT INTO fbref_control.page_frontier (
                        target_id, page_kind, canonical_url, source_ids,
                        refresh_policy, priority, created_at, updated_at
                    ) VALUES (%s, %s, %s, %s::jsonb, %s, %s, %s, %s)
                    """,
                    (
                        target_id,
                        page_kind,
                        f"https://example.invalid/{target_id}",
                        json.dumps(source_ids),
                        refresh_policy,
                        priority,
                        created_at,
                        created_at,
                    ),
                )

            insert_target(
                index_target,
                "competition_index",
                {},
                current_policy,
                "1950-01-01T00:00:00Z",
            )
            for position, target_id in enumerate(match_targets):
                insert_target(
                    target_id,
                    "match",
                    {
                        "competition_id": male_competition,
                        "season_id": season_id,
                        "match_id": str(position),
                    },
                    current_policy,
                    f"196{position}-01-01T00:00:00Z",
                    65,
                )
            insert_target(
                season_target,
                "season",
                {
                    "competition_id": male_competition,
                    "season_id": season_id,
                },
                current_policy,
                "1940-01-01T00:00:00Z",
                60,
            )
            insert_target(
                fresh_schedule_target,
                "schedule",
                {
                    "competition_id": male_competition,
                    "season_id": season_id,
                },
                current_policy,
                datetime.now(timezone.utc).isoformat(),
            )
            insert_target(
                stats_target,
                "season_stats",
                {
                    "competition_id": male_competition,
                    "season_id": season_id,
                },
                current_policy,
                "1930-01-01T00:00:00Z",
                55,
            )
            insert_target(
                player_target,
                "player",
                {
                    "competition_id": male_competition,
                    "season_id": season_id,
                },
                current_policy,
                "1900-01-01T00:00:00Z",
                100,
            )
            insert_target(
                historical_target,
                "match",
                {
                    "competition_id": male_competition,
                    "season_id": season_id,
                },
                "historical_once",
                "1890-01-01T00:00:00Z",
                1000,
            )
            for gender, competition_id in (
                ("female", female_competition),
                ("unknown", unknown_competition),
            ):
                insert_target(
                    f"fbref:test:{gender}-match:{suffix}",
                    "match",
                    {
                        "competition_id": competition_id,
                        "season_id": season_id,
                    },
                    current_policy,
                    "1880-01-01T00:00:00Z",
                    2000,
                )

        wrapped = _RollbackOnlyConnection(connection)
        store = ControlStore(dsn, connection_factory=lambda _dsn: wrapped)
        current_policies = [current_policy]

        first = store.create_due_run_cohort(
            run_id,
            refresh_policies=current_policies,
            limit=5,
        )
        # Season enrichment stays below the match/schedule drain even when
        # its discovery timestamp is decades older.
        assert [item.target_id for item in first] == [
            index_target,
            *match_targets,
        ]
        assert [item.ordinal for item in first] == list(range(5))

        second = store.create_due_run_cohort(
            run_id,
            refresh_policies=current_policies,
            limit=1,
        )
        third = store.create_due_run_cohort(
            run_id,
            refresh_policies=current_policies,
            limit=1,
        )
        fourth = store.create_due_run_cohort(
            run_id,
            refresh_policies=current_policies,
            limit=1,
        )
        fifth = store.create_due_run_cohort(
            run_id,
            refresh_policies=current_policies,
            limit=1,
        )
        assert [item.target_id for item in second] == [fresh_schedule_target]
        assert [item.target_id for item in third] == [season_target]
        assert [item.target_id for item in fourth] == [stats_target]
        assert [item.target_id for item in fifth] == [player_target]
        selected = {
            *(item.target_id for item in first),
            second[0].target_id,
            third[0].target_id,
            fourth[0].target_id,
            fifth[0].target_id,
        }
        assert historical_target not in selected
        assert not any("female-match" in item for item in selected)
        assert not any("unknown-match" in item for item in selected)
    finally:
        connection.rollback()
        connection.close()


def test_two_runs_cannot_admit_the_same_frontier_target_concurrently(
    isolated_postgres_uri,
):
    psycopg2 = pytest.importorskip("psycopg2")
    dsn = isolated_postgres_uri
    suffix = uuid.uuid4().hex
    run_ids = (str(uuid.uuid4()), str(uuid.uuid4()))
    target_id = f"fbref:test:concurrent-index:{suffix}"
    refresh_policy = f"concurrent-current-{suffix}"
    setup = psycopg2.connect(dsn)
    try:
        with setup.cursor() as cursor:
            for run_id in run_ids:
                cursor.execute(
                    """
                    INSERT INTO fbref_control.crawl_run (
                        run_id, run_type, status, request_limit, byte_limit
                    ) VALUES (%s, 'current-concurrency-test', 'running', 1, 1)
                    """,
                    (run_id,),
                )
            cursor.execute(
                """
                INSERT INTO fbref_control.page_frontier (
                    target_id, page_kind, canonical_url, source_ids,
                    refresh_policy, priority
                    ) VALUES (%s, 'competition_index', %s, '{}'::jsonb,
                              %s, 1000000)
                    """,
                    (
                        target_id,
                        f"https://example.invalid/{target_id}",
                        refresh_policy,
                    ),
                )
        setup.commit()

        barrier = threading.Barrier(2)

        def admit(run_id):
            barrier.wait(timeout=5)
            return ControlStore(dsn).create_due_run_cohort(
                run_id,
                refresh_policies=[refresh_policy],
                limit=1,
            )

        with ThreadPoolExecutor(max_workers=2) as executor:
            admitted = list(executor.map(admit, run_ids))

        assert sum(len(items) for items in admitted) == 1
        with setup.cursor() as cursor:
            cursor.execute(
                """
                SELECT count(*)
                FROM fbref_control.run_target AS target
                JOIN fbref_control.crawl_run AS run USING (run_id)
                WHERE target.target_id = %s
                  AND target.status IN ('pending', 'leased', 'retry')
                  AND run.status IN ('pending', 'running')
                """,
                (target_id,),
            )
            assert cursor.fetchone()[0] == 1
    finally:
        setup.close()


def test_publication_guard_blocks_release_or_takeover_until_write_finishes(
    isolated_postgres_uri,
):
    psycopg2 = pytest.importorskip("psycopg2")
    dsn = isolated_postgres_uri
    run_id = str(uuid.uuid4())
    source = f"fbref-test-{uuid.uuid4().hex}"
    setup = psycopg2.connect(dsn)
    blocker = psycopg2.connect(dsn)
    store = ControlStore(dsn)
    try:
        with setup.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.crawl_run (
                    run_id, run_type, status, request_limit, byte_limit
                ) VALUES (%s, 'publication-guard-test', 'running', 0, 0)
                """,
                (run_id,),
            )
        setup.commit()
        store.acquire_publication_lock(
            run_id,
            dag_id="fbref-publication-guard-test",
            source=source,
            ttl_seconds=60,
        )

        with store.guard_publication_lock(run_id, source=source):
            with blocker.cursor() as cursor:
                cursor.execute("SET LOCAL lock_timeout = '250ms'")
                with pytest.raises(psycopg2.errors.LockNotAvailable):
                    cursor.execute(
                        """
                        SELECT source FROM fbref_control.publication_lock
                        WHERE source = %s FOR UPDATE
                        """,
                        (source,),
                    )
            blocker.rollback()

        with blocker.cursor() as cursor:
            cursor.execute(
                """
                SELECT source FROM fbref_control.publication_lock
                WHERE source = %s FOR UPDATE NOWAIT
                """,
                (source,),
            )
            assert cursor.fetchone()[0] == source
        blocker.rollback()
    finally:
        blocker.rollback()
        blocker.close()
        setup.close()


def _seed_airflow_owner_publication_lock(
    store,
    *,
    owner,
    contender,
    source,
    airflow_run_id,
    dag_state,
    task_states=(),
    owner_dag_id="dag_ingest_fbref",
):
    """Install exact Airflow DagRun evidence and an active owner lock."""

    with store._transaction() as cursor:
        cursor.execute(
            """
            CREATE TABLE public.dag_run (
                dag_id text NOT NULL,
                run_id text NOT NULL,
                state text NOT NULL,
                PRIMARY KEY (dag_id, run_id)
            )
            """
        )
        cursor.execute(
            """
            CREATE TABLE public.task_instance (
                dag_id text NOT NULL,
                run_id text NOT NULL,
                task_id text NOT NULL,
                state text,
                PRIMARY KEY (dag_id, run_id, task_id)
            )
            """
        )
        cursor.execute(
            """
            INSERT INTO fbref_control.crawl_run (
                run_id, run_type, status, request_limit, byte_limit, metadata
            ) VALUES
                (%s, 'current', 'running', 100, 1000, %s::jsonb),
                (%s, 'current', 'running', 100, 1000, '{}'::jsonb)
            """,
            (
                owner,
                json.dumps({"airflow_run_id": airflow_run_id}),
                contender,
            ),
        )
        if dag_state is not None:
            cursor.execute(
                "INSERT INTO public.dag_run VALUES (%s, %s, %s)",
                (owner_dag_id, airflow_run_id, dag_state),
            )
        for ordinal, task_state in enumerate(task_states):
            cursor.execute(
                "INSERT INTO public.task_instance VALUES (%s, %s, %s, %s)",
                (owner_dag_id, airflow_run_id, f"task_{ordinal}", task_state),
            )
    store.acquire_publication_lock(
        owner,
        dag_id=owner_dag_id,
        source=source,
        ttl_seconds=18 * 60 * 60,
    )


def test_terminal_airflow_owner_lock_is_taken_over_without_waiting_for_ttl(
    isolated_postgres_uri,
):
    store = ControlStore(isolated_postgres_uri)
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    airflow_run_id = "manual__2026-11-12T00:00:00+00:00"
    source = f"fbref-test-{uuid.uuid4().hex}"
    with store._transaction() as cursor:
        cursor.execute(
            """
            CREATE TABLE public.dag_run (
                dag_id text NOT NULL,
                run_id text NOT NULL,
                state text NOT NULL,
                PRIMARY KEY (dag_id, run_id)
            )
            """
        )
        cursor.execute(
            """
            CREATE TABLE public.task_instance (
                dag_id text NOT NULL,
                run_id text NOT NULL,
                task_id text NOT NULL,
                state text,
                PRIMARY KEY (dag_id, run_id, task_id)
            )
            """
        )
        cursor.execute(
            """
            INSERT INTO fbref_control.crawl_run (
                run_id, run_type, status, request_limit, byte_limit, metadata
            ) VALUES
                (%s, 'current', 'running', 100, 1000, %s::jsonb),
                (%s, 'current', 'running', 100, 1000, '{}'::jsonb)
            """,
            (
                owner,
                json.dumps({"airflow_run_id": airflow_run_id}),
                contender,
            ),
        )
        cursor.execute(
            "INSERT INTO public.dag_run VALUES ('dag_ingest_fbref', %s, 'failed')",
            (airflow_run_id,),
        )
    store.acquire_publication_lock(
        owner,
        dag_id="dag_ingest_fbref",
        source=source,
        ttl_seconds=18 * 60 * 60,
    )

    result = store.acquire_publication_lock(
        contender,
        dag_id="dag_ingest_fbref",
        source=source,
        ttl_seconds=18 * 60 * 60,
    )

    assert result["acquired"] is True
    assert str(result["owner_run_id"]) == contender
    with store._transaction() as cursor:
        cursor.execute(
            "SELECT owner_run_id, metadata FROM fbref_control.publication_lock WHERE source = %s",
            (source,),
        )
        lock = cursor.fetchone()
    assert str(lock["owner_run_id"]) == contender
    assert lock["metadata"]["takeover"] == {
        "reason": "airflow_owner_terminal",
        "previous_owner_run_id": owner,
        "previous_owner_dag_id": "dag_ingest_fbref",
        "previous_airflow_run_id": airflow_run_id,
        "previous_airflow_state": "failed",
    }


def test_terminal_success_airflow_owner_lock_is_taken_over_immediately(
    isolated_postgres_uri,
):
    store = ControlStore(isolated_postgres_uri)
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    airflow_run_id = "scheduled__2026-11-11T21:07:00+00:00"
    source = f"fbref-test-{uuid.uuid4().hex}"
    _seed_airflow_owner_publication_lock(
        store,
        owner=owner,
        contender=contender,
        source=source,
        airflow_run_id=airflow_run_id,
        dag_state="success",
    )

    result = store.acquire_publication_lock(
        contender,
        dag_id="dag_ingest_fbref",
        source=source,
        ttl_seconds=18 * 60 * 60,
    )

    assert result["acquired"] is True
    assert result["idempotent"] is False
    assert str(result["owner_run_id"]) == contender
    with store._transaction() as cursor:
        cursor.execute(
            """
            SELECT owner_run_id, released_at,
                   expires_at > clock_timestamp() AS active, metadata
            FROM fbref_control.publication_lock WHERE source = %s
            """,
            (source,),
        )
        lock = cursor.fetchone()
    assert str(lock["owner_run_id"]) == contender
    assert lock["released_at"] is None
    assert lock["active"] is True
    assert lock["metadata"]["takeover"] == {
        "reason": "airflow_owner_terminal",
        "previous_owner_run_id": owner,
        "previous_owner_dag_id": "dag_ingest_fbref",
        "previous_airflow_run_id": airflow_run_id,
        "previous_airflow_state": "success",
    }


@pytest.mark.parametrize("dag_state", ["running", None])
def test_nonterminal_or_missing_airflow_run_blocks_takeover(
    isolated_postgres_uri,
    dag_state,
):
    store = ControlStore(isolated_postgres_uri)
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    airflow_run_id = "manual__2026-11-12T00:00:00+00:00"
    source = f"fbref-test-{uuid.uuid4().hex}"
    _seed_airflow_owner_publication_lock(
        store,
        owner=owner,
        contender=contender,
        source=source,
        airflow_run_id=airflow_run_id,
        dag_state=dag_state,
    )

    with pytest.raises(StateConflict, match="locked by another"):
        store.acquire_publication_lock(
            contender,
            dag_id="dag_ingest_fbref",
            source=source,
            ttl_seconds=18 * 60 * 60,
        )

    with store._transaction() as cursor:
        cursor.execute(
            "SELECT owner_run_id, metadata FROM fbref_control.publication_lock WHERE source = %s",
            (source,),
        )
        lock = cursor.fetchone()
    assert str(lock["owner_run_id"]) == owner
    assert lock["metadata"] == {}


@pytest.mark.parametrize(
    "task_state",
    [
        "running",
        "queued",
        "restarting",
        "scheduled",
        "up_for_retry",
        "up_for_reschedule",
        "deferred",
    ],
)
def test_active_airflow_task_blocks_takeover_of_failed_owner(
    isolated_postgres_uri,
    task_state,
):
    store = ControlStore(isolated_postgres_uri)
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    airflow_run_id = "manual__2026-11-12T00:00:00+00:00"
    source = f"fbref-test-{uuid.uuid4().hex}"
    _seed_airflow_owner_publication_lock(
        store,
        owner=owner,
        contender=contender,
        source=source,
        airflow_run_id=airflow_run_id,
        dag_state="failed",
        task_states=[task_state],
    )

    with pytest.raises(StateConflict, match="locked by another"):
        store.acquire_publication_lock(
            contender,
            dag_id="dag_ingest_fbref",
            source=source,
            ttl_seconds=18 * 60 * 60,
        )

    with store._transaction() as cursor:
        cursor.execute(
            "SELECT owner_run_id, metadata FROM fbref_control.publication_lock WHERE source = %s",
            (source,),
        )
        lock = cursor.fetchone()
    assert str(lock["owner_run_id"]) == owner
    assert lock["metadata"] == {}


def test_publication_guard_rejects_terminal_owner_but_retains_nonterminal(
    isolated_postgres_uri,
):
    store = ControlStore(isolated_postgres_uri)
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    airflow_run_id = "manual__2026-11-12T00:00:00+00:00"
    source = f"fbref-test-{uuid.uuid4().hex}"
    _seed_airflow_owner_publication_lock(
        store,
        owner=owner,
        contender=contender,
        source=source,
        airflow_run_id=airflow_run_id,
        dag_state="failed",
    )

    with pytest.raises(StateConflict, match="terminal"):
        with store.guard_publication_lock(owner, source=source):
            raise AssertionError("a terminal owner must not receive a fence")

    with store._transaction() as cursor:
        cursor.execute(
            """
            UPDATE public.dag_run
            SET state = 'running'
            WHERE dag_id = %s AND run_id = %s
            """,
            ("dag_ingest_fbref", airflow_run_id),
        )
    with store.guard_publication_lock(owner, source=source) as guard:
        assert str(guard["owner_run_id"]) == owner
        assert guard["active"] is True

    with store._transaction() as cursor:
        cursor.execute(
            """
            SELECT owner_run_id, released_at, metadata
            FROM fbref_control.publication_lock WHERE source = %s
            """,
            (source,),
        )
        lock = cursor.fetchone()
    assert str(lock["owner_run_id"]) == owner
    assert lock["released_at"] is None
    assert lock["metadata"] == {}


def test_raw_baseline_and_attempt_set_are_durably_anchored(
    isolated_postgres_uri,
):
    psycopg2 = pytest.importorskip("psycopg2")
    dsn = isolated_postgres_uri
    run_id = str(uuid.uuid4())
    setup = psycopg2.connect(dsn)
    try:
        with setup.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.crawl_run (
                    run_id, run_type, status, request_limit, byte_limit
                ) VALUES (%s, 'raw-anchor-test', 'running', 0, 0)
                """,
                (run_id,),
            )
        setup.commit()

        store = ControlStore(dsn)
        evidence = {
            "schema_version": "fbref-raw-inventory-v2",
            "raw_root_sha256": "a" * 64,
            "object_count": 0,
            "encoded_bytes": 0,
            "fingerprint_sha256": "b" * 64,
            "baseline_sha256": "c" * 64,
        }
        barrier = threading.Barrier(2)

        def anchor_same_baseline():
            barrier.wait(timeout=5)
            return ControlStore(dsn).record_raw_baseline(run_id, evidence)

        with ThreadPoolExecutor(max_workers=2) as executor:
            anchored = list(
                executor.map(lambda _item: anchor_same_baseline(), range(2))
            )
        assert sorted(item["idempotent"] for item in anchored) == [False, True]
        assert store.get_raw_baseline(run_id) == evidence
        with pytest.raises(StateConflict, match="different raw baseline"):
            store.record_raw_baseline(
                run_id, {**evidence, "baseline_sha256": "d" * 64}
            )

        sealed = store.seal_raw_fetch_attempts(run_id)
        assert sealed["successful_attempt_count"] == 0
        assert sealed["idempotent"] is False
        assert store.seal_raw_fetch_attempts(run_id)["idempotent"] is True
        assert store.claim_targets(run_id, "late-worker") == []
    finally:
        setup.close()


def test_candidate_scope_matches_the_full_frontier_rollup_and_ordering():
    """#1319: narrowing the scope CTE to batch candidates must change nothing.

    The rollup rows of every admitted target must be byte-identical to the
    unchanged full-frontier ``_FRONTIER_SCOPE_CTE``, and the admitted ordered
    list must still follow the admission tiers - including targets whose scope
    exists only through provenance edges.
    """
    psycopg2 = pytest.importorskip("psycopg2")
    dsn = _postgres_uri()
    connection = psycopg2.connect(
        dsn,
        application_name="fbref-candidate-scope-test",
        options="-c statement_timeout=30000",
    )
    suffix = uuid.uuid4().hex
    run_id = str(uuid.uuid4())
    snapshot_id = str(uuid.uuid4())
    male = f"cand-male-{suffix}"
    female = f"cand-female-{suffix}"
    dormant = f"cand-dormant-{suffix}"
    current_season = f"2026-{suffix}"
    past_season = f"2019-{suffix}"
    policy = f"cand-current-{suffix}"

    index_target = f"fbref:cand:index:{suffix}"
    season_target = f"fbref:cand:season:{suffix}"
    match_target = f"fbref:cand:match:{suffix}"
    carried_target = f"fbref:cand:carried:{suffix}"
    both_target = f"fbref:cand:both:{suffix}"
    orphan_target = f"fbref:cand:orphan:{suffix}"
    female_target = f"fbref:cand:female:{suffix}"
    dormant_target = f"fbref:cand:dormant:{suffix}"
    past_target = f"fbref:cand:past:{suffix}"
    all_targets = [
        index_target,
        season_target,
        match_target,
        carried_target,
        both_target,
        orphan_target,
        female_target,
        dormant_target,
        past_target,
    ]

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.crawl_run (
                    run_id, run_type, status, request_limit, byte_limit
                ) VALUES (%s, 'current-semantic-test', 'running', 100, 52428800)
                """,
                (run_id,),
            )
            cursor.execute(
                """
                INSERT INTO fbref_control.registry_snapshot (
                    snapshot_id, run_id, successful, fetched_at
                ) VALUES (%s, %s, true, clock_timestamp())
                """,
                (snapshot_id, run_id),
            )
            for competition_id, gender, crawl_state in (
                (male, "male", "active"),
                (female, "female", "active"),
                (dormant, "male", "quarantined"),
            ):
                cursor.execute(
                    """
                    INSERT INTO fbref_control.competition_registry (
                        competition_id, canonical_url, name, gender,
                        classification, crawl_state, first_seen_at,
                        last_seen_at, first_snapshot_id, last_snapshot_id
                    ) VALUES (
                        %s, %s, %s, %s, 'test', %s,
                        clock_timestamp(), clock_timestamp(), %s, %s
                    )
                    """,
                    (
                        competition_id,
                        f"https://example.invalid/{competition_id}",
                        competition_id,
                        gender,
                        crawl_state,
                        snapshot_id,
                        snapshot_id,
                    ),
                )
            for competition_id, season_id, is_current in (
                (male, current_season, True),
                (male, past_season, False),
                (female, current_season, True),
                (dormant, current_season, True),
            ):
                cursor.execute(
                    """
                    INSERT INTO fbref_control.season_registry (
                        competition_id, season_id, canonical_url, label,
                        is_current, first_seen_at, last_seen_at,
                        first_snapshot_id, last_snapshot_id
                    ) VALUES (
                        %s, %s, %s, 'test', %s,
                        clock_timestamp(), clock_timestamp(), %s, %s
                    )
                    """,
                    (
                        competition_id,
                        season_id,
                        f"https://example.invalid/{competition_id}/{season_id}",
                        is_current,
                        snapshot_id,
                        snapshot_id,
                    ),
                )

            def insert_target(
                target_id, page_kind, source_ids, created_at, priority=0
            ):
                cursor.execute(
                    """
                    INSERT INTO fbref_control.page_frontier (
                        target_id, page_kind, canonical_url, source_ids,
                        refresh_policy, priority, created_at, updated_at
                    ) VALUES (%s, %s, %s, %s::jsonb, %s, %s, %s, %s)
                    """,
                    (
                        target_id,
                        page_kind,
                        f"https://example.invalid/{target_id}",
                        json.dumps(source_ids),
                        policy,
                        priority,
                        created_at,
                        created_at,
                    ),
                )

            def insert_edge(child, competition_id, season_id):
                cursor.execute(
                    """
                    INSERT INTO fbref_control.frontier_provenance (
                        provenance_id, parent_target_id, child_target_id,
                        relation, carried_competition_id, carried_season_id,
                        parent_content_hash, parser_version
                    ) VALUES (%s, %s, %s, 'discovered', %s, %s, %s, %s)
                    """,
                    (
                        str(uuid.uuid4()),
                        index_target,
                        child,
                        competition_id,
                        season_id,
                        f"hash-{suffix}",
                        f"parser-{suffix}",
                    ),
                )

            male_current = {
                "competition_id": male,
                "season_id": current_season,
            }
            insert_target(
                index_target, "competition_index", {}, "1950-01-01T00:00:00Z"
            )
            insert_target(
                season_target, "season", male_current, "1940-01-01T00:00:00Z", 60
            )
            insert_target(
                match_target, "match", male_current, "1960-01-01T00:00:00Z", 65
            )
            # Scope carried only by a provenance edge - no source_ids at all.
            insert_target(
                carried_target, "squad", {}, "1961-01-01T00:00:00Z", 10
            )
            insert_edge(carried_target, male, current_season)
            # Scope declared twice: source_ids and a matching edge.
            insert_target(
                both_target, "squad", male_current, "1962-01-01T00:00:00Z", 9
            )
            insert_edge(both_target, male, current_season)
            # No scope anywhere.
            insert_target(
                orphan_target, "squad", {}, "1963-01-01T00:00:00Z", 8
            )
            insert_target(
                female_target,
                "match",
                {"competition_id": female, "season_id": current_season},
                "1880-01-01T00:00:00Z",
                2000,
            )
            insert_target(
                dormant_target,
                "match",
                {"competition_id": dormant, "season_id": current_season},
                "1881-01-01T00:00:00Z",
                2000,
            )
            insert_target(
                past_target,
                "match",
                {"competition_id": male, "season_id": past_season},
                "1882-01-01T00:00:00Z",
                2000,
            )

            candidate_sql = (
                "        SELECT probe.target_id\n"
                "        FROM unnest(%s::text[]) AS probe(target_id)"
            )
            cursor.execute(
                _FRONTIER_SCOPE_CTE
                + """
                SELECT * FROM scope_rollup
                WHERE target_id = ANY(%s::text[]) ORDER BY target_id
                """,
                (all_targets,),
            )
            full_rollup = cursor.fetchall()
            cursor.execute(
                _frontier_scope_cte_for_candidates(candidate_sql)
                + """
                SELECT * FROM scope_rollup ORDER BY target_id
                """,
                (all_targets,),
            )
            narrow_rollup = cursor.fetchall()

        assert full_rollup == narrow_rollup
        assert len(full_rollup) >= 6

        wrapped = _RollbackOnlyConnection(connection)
        store = ControlStore(dsn, connection_factory=lambda _dsn: wrapped)
        cohort = store.create_due_run_cohort(
            run_id, refresh_policies=[policy], limit=6
        )
        assert [item.target_id for item in cohort] == [
            index_target,
            match_target,
            season_target,
        ]

        leases = store.claim_targets(
            run_id, "worker-1", limit=6, refresh_policies=[policy]
        )
        assert sorted(lease.target_id for lease in leases) == sorted(
            item.target_id for item in cohort
        )
        # With the urgent cohort leased, spare capacity can admit both rosters.
        extra = store.create_due_run_cohort(run_id, refresh_policies=[policy], limit=2)
        assert [item.target_id for item in extra] == [carried_target, both_target]

    finally:
        connection.rollback()
        connection.close()


def test_1325_resumed_enrichment_yields_to_new_urgent_and_uses_spare_capacity(isolated_postgres_uri):
    """Real SQL: large old cohort, a new urgent target, then a quiet wave."""
    from scrapers.fbref.control import FrontierTarget
    store = ControlStore(isolated_postgres_uri)
    run = store.create_run("current", request_limit=100, byte_limit=50*1024*1024)
    store.start_run(run)
    snap = str(uuid.uuid4())
    with store._transaction() as cursor:
        cursor.execute("""INSERT INTO fbref_control.registry_snapshot(snapshot_id,successful,fetched_at)
                          VALUES (%s,true,clock_timestamp())""", (snap,))
        cursor.execute("""INSERT INTO fbref_control.competition_registry(
          competition_id,canonical_url,name,gender,classification,crawl_state,
          first_seen_at,last_seen_at,first_snapshot_id,last_snapshot_id)
          VALUES ('9','https://fbref.com/en/comps/9','Premier League','male','league:club','active',
                  clock_timestamp(),clock_timestamp(),%s,%s)""", (snap,snap))
        cursor.execute("""INSERT INTO fbref_control.season_registry(
          competition_id,season_id,canonical_url,is_current,
          first_seen_at,last_seen_at,first_snapshot_id,last_snapshot_id)
          VALUES ('9','2026-2027','https://fbref.com/en/comps/9/2026-2027',true,
                  clock_timestamp(),clock_timestamp(),%s,%s)""", (snap,snap))
    targets = [FrontierTarget(f"squad-{i}", "squad", f"https://fbref.com/en/squads/{i}/Team",
               {"competition_id":"9", "season_id":"2026-2027"}, "weekly", 999) for i in range(80)]
    for target in targets:
        store.upsert_frontier_target(target)
    with store._transaction() as cursor:
        cursor.execute("UPDATE fbref_control.page_frontier SET state='quarantined' WHERE target_id='squad-0'")
        cursor.execute("""UPDATE fbref_control.page_frontier SET state='retry',
          retry_after=clock_timestamp()+interval '1 day' WHERE target_id='squad-1'""")
    assert store.normalize_current_enrichment() == 79
    assert store.normalize_current_enrichment() == 0
    assert store.get_frontier_target("squad-0")["refresh_policy"] == "weekly"
    retry = store.get_frontier_target("squad-1")
    assert retry["state"] == "retry" and retry["retry_after"] > datetime.now(timezone.utc)
    assert retry["refresh_policy"] == "monthly" and retry["next_fetch_at"] is None
    old = store.create_due_run_cohort(run, refresh_policies=["weekly","monthly","daily"], limit=25)
    assert len(old) == 25
    store.upsert_frontier_target(FrontierTarget("urgent", "match", "https://fbref.com/en/matches/12345678",
        {"competition_id":"9", "season_id":"2026-2027"}, "daily", 1))
    assert store.claim_targets(run, "worker", limit=25) == []
    assert store.count_skipped_enrichment(run, [t.target_id for t in old]) == 25
    cohort = store.create_due_run_cohort(run, limit=25)
    leases = store.claim_targets(run, "worker", limit=25)
    assert leases[0].target_id == "urgent"
    assert sum(t.page_kind == "squad" for t in leases) == 6
    assert len(leases) == len(cohort) == 7
    # Complete the wave; no urgent remains, so the next wave can use spare capacity.
    with store._transaction() as cursor:
        cursor.execute("""UPDATE fbref_control.page_frontier SET state='fetched',
          last_fetched_at=clock_timestamp(), next_fetch_at=clock_timestamp()+interval '28 days',
          claim_token=NULL, lease_expires_at=NULL, lease_run_id=NULL, lease_refresh_id=NULL, leased_by=NULL
          WHERE target_id=ANY(%s::text[])""", ([t.target_id for t in leases],))
        cursor.execute("UPDATE fbref_control.run_target SET status='succeeded' WHERE run_id=%s AND status='leased'", (run,))
    spare = store.create_due_run_cohort(run, limit=25)
    assert len(spare) == 25
    assert len(store.claim_targets(run, "worker", limit=25)) == 25


def test_wave2_summary_rollup_fast_path_and_history_reconcile(
    isolated_postgres_uri,
):
    """Real PostgreSQL 16 verification of all Wave 2 summary-rollup SQL paths."""
    from scrapers.fbref.control import FrontierTarget

    store = ControlStore(isolated_postgres_uri)
    snap = str(uuid.uuid4())
    with store._transaction() as cursor:
        cursor.execute(
            """INSERT INTO fbref_control.registry_snapshot(snapshot_id,successful,fetched_at)
               VALUES (%s,true,clock_timestamp())""",
            (snap,),
        )
        cursor.execute(
            """INSERT INTO fbref_control.competition_registry(
                 competition_id,canonical_url,name,gender,classification,crawl_state,
                 first_seen_at,last_seen_at,first_snapshot_id,last_snapshot_id)
               VALUES ('9','https://fbref.com/en/comps/9','Premier League','male','league:club','active',
                       clock_timestamp(),clock_timestamp(),%s,%s)""",
            (snap, snap),
        )
        cursor.execute(
            """INSERT INTO fbref_control.season_registry(
                 competition_id,season_id,canonical_url,is_current,
                 first_seen_at,last_seen_at,first_snapshot_id,last_snapshot_id)
               VALUES ('9','2026-2027','https://fbref.com/en/comps/9/2026-2027',true,
                       clock_timestamp(),clock_timestamp(),%s,%s),
                      ('9','2025-2026','https://fbref.com/en/comps/9/2025-2026',false,
                       clock_timestamp(),clock_timestamp(),%s,%s)""",
            (snap, snap, snap, snap),
        )

    store.upsert_frontier_target(
        FrontierTarget(
            "fbref:squad:wave2-cur",
            "squad",
            "https://fbref.com/en/squads/11111111/Team",
            {"competition_id": "9", "season_id": "2026-2027"},
            "weekly",
            50,
        )
    )
    store.upsert_frontier_target(
        FrontierTarget(
            "fbref:match:wave2-cur",
            "match",
            "https://fbref.com/en/matches/22222222/Match",
            {"competition_id": "9", "season_id": "2026-2027", "match_id": "22222222"},
            "daily",
            80,
        )
    )
    store.upsert_frontier_target(
        FrontierTarget(
            "fbref:season:9:2025-2026",
            "season",
            "https://fbref.com/en/comps/9/2025-2026/2025-2026-Stats",
            {"competition_id": "9", "season_id": "2025-2026"},
            "historical_once",
            10,
        )
    )
    store.upsert_frontier_target(
        FrontierTarget(
            "fbref:match:wave2-hist",
            "match",
            "https://fbref.com/en/matches/33333333/Hist-Match",
            {},
            "historical_once",
            10,
        )
    )
    with store._transaction() as cursor:
        cursor.execute(
            """INSERT INTO fbref_control.frontier_provenance(
                 provenance_id,parent_target_id,child_target_id,relation,
                 carried_competition_id,carried_season_id,
                 parent_content_hash,parser_version)
               VALUES (%s,'fbref:season:9:2025-2026','fbref:match:wave2-hist','match',
                       '9','2025-2026','hash-wave2','parser-wave2')""",
            (str(uuid.uuid4()),),
        )

    store.backfill_page_scopes(batch_size=100)
    store.refresh_page_scopes()

    with store._transaction() as cursor:
        assert store._summary_rollup_ready(cursor) is True
        full_cte = store._full_frontier_scope_cte(cursor)
        assert "WITH canonical_scope AS" in full_cte
        assert "scope_frontier.source" in full_cte

    # 1. Full and targeted reconcile_frontier_scope
    assert isinstance(store.reconcile_frontier_scope(), dict)
    assert isinstance(
        store.reconcile_frontier_scope(target_ids=["fbref:match:wave2-hist"]), dict
    )

    # 2. normalize_current_enrichment moves current squad weekly -> monthly
    store.normalize_current_enrichment()
    assert store.get_frontier_target("fbref:squad:wave2-cur")["refresh_policy"] == "monthly"

    # 3. Verify canonical_scope join used by HistoryCampaign.reconcile() without importing bs4
    with store._transaction() as cursor:
        cursor.execute(
            """INSERT INTO fbref_control.history_campaign_season(
                 campaign_id,competition_id,season_id,year,canonical_url,state)
               VALUES ('adult-men-2026-v1','9','2025-2026',2025,
                       'https://fbref.com/en/comps/9/2025-2026/2025-2026-Stats','in_progress')"""
        )
        cursor.execute(
            full_cte
            + """
            SELECT campaign.competition_id, campaign.season_id,
                   count(DISTINCT frontier.target_id) AS discovered,
                   bool_or(frontier.page_kind='season') AS root_seen
            FROM fbref_control.history_campaign_season campaign
            LEFT JOIN canonical_scope scope
              ON scope.competition_id = campaign.competition_id
             AND scope.season_id = campaign.season_id
             AND scope.source = 'fbref'
            LEFT JOIN fbref_control.page_frontier frontier
              ON frontier.target_id = scope.target_id
             AND frontier.page_kind = ANY(ARRAY['season','season_stats','schedule','standings','squad','match'])
             AND strpos(frontier.canonical_url, '#superseded:') = 0
            WHERE campaign.campaign_id = 'adult-men-2026-v1'
              AND campaign.state IN ('in_progress', 'pending')
            GROUP BY campaign.competition_id, campaign.season_id
            """
        )
        row = cursor.fetchone()
        assert row["competition_id"] == "9"
        assert row["season_id"] == "2025-2026"
        assert row["discovered"] == 2
        assert row["root_seen"] is True

    # 4. Backfill history run pin + create_due_run_cohort + claim_targets
    backfill_run = store.create_run("backfill", request_limit=100, byte_limit=50 * 1024 * 1024)
    store.start_run(backfill_run)
    with store._transaction() as cursor:
        cursor.execute(
            """UPDATE fbref_control.crawl_run
               SET metadata = metadata || %s::jsonb
               WHERE run_id = %s""",
            (
                json.dumps(
                    {
                        "history_campaign": "adult-men-2026-v1",
                        "history_seasons": [
                            {
                                "competition_id": "9",
                                "season_id": "2025-2026",
                                "canonical_url": "https://fbref.com/en/comps/9/2025-2026/2025-2026-Stats",
                                "direct_match_only": False,
                            }
                        ],
                    }
                ),
                backfill_run,
            ),
        )
    cohort = store.create_due_run_cohort(
        backfill_run,
        page_kinds=("season", "match"),
        refresh_policies=("historical_once",),
        limit=5,
    )
    assert sorted(item.target_id for item in cohort) == [
        "fbref:match:wave2-hist",
        "fbref:season:9:2025-2026",
    ]
    leases = store.claim_targets(
        backfill_run,
        "worker-1",
        page_kinds=("season", "match"),
        refresh_policies=("historical_once",),
        limit=5,
    )
    assert sorted(lease.target_id for lease in leases) == [
        "fbref:match:wave2-hist",
        "fbref:season:9:2025-2026",
    ]

    # 5. Current run get_run_summary via summary rollup CTE
    current_run = store.create_run("current", request_limit=100, byte_limit=50 * 1024 * 1024)
    store.start_run(current_run)
    run_summary = store.get_run_summary(current_run)
    assert run_summary["run_id"] == current_run

    # 6. record_dataset_manifest_batch: insert, idempotent repeat, and conflict
    entries = [
        {
            "target_id": "fbref:match:wave2-cur",
            "content_hash": "hash-m1",
            "parser_version": "pv1",
            "dataset": "typed:match_meta",
            "availability": "available",
            "parse_status": "succeeded",
            "persistence_status": "succeeded",
            "validation_status": "succeeded",
            "row_count": 1,
        },
        {
            "target_id": "fbref:match:wave2-cur",
            "content_hash": "hash-m1",
            "parser_version": "pv1",
            "dataset": "typed:lineups",
            "availability": "available",
            "parse_status": "succeeded",
            "persistence_status": "succeeded",
            "validation_status": "succeeded",
            "row_count": 22,
        },
    ]
    store.record_dataset_manifest_batch(entries)
    store.record_dataset_manifest_batch(entries)
    with pytest.raises(StateConflict):
        store.record_dataset_manifest_batch([{**entries[0], "row_count": 2}])
