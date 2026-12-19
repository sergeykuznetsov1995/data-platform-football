"""Offline regressions for WhoScored's Zero-Trino default and legacy Trino identity."""

import multiprocessing
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from pyiceberg.catalog.sql import SqlCatalog

from scrapers.whoscored import history
from scrapers.whoscored.catalog import (
    CatalogCompetition,
    CatalogSeason,
    WhoScoredCatalog,
)
from scrapers.whoscored.domain import WhoScoredScope
from scrapers.whoscored.repository import WhoScoredRepository


def test_default_repository_opens_zero_trino_connections(monkeypatch, tmp_path):
    monkeypatch.delenv("TRINO_SRC_WHOSCORED_PASSWORD", raising=False)
    monkeypatch.delenv("WHOSCORED_BRONZE_WRITER", raising=False)
    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path))
    with patch("trino.dbapi.connect") as connect:
        repository = WhoScoredRepository()
        assert repository.uses_pyiceberg is True
        assert repository.trino is None
        assert repository.budget is None
        repository.close()
    connect.assert_not_called()


def test_repository_reads_and_writes_reconnect_with_source_identity(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("WHOSCORED_BRONZE_WRITER", "trino")
    monkeypatch.setenv("TRINO_USER", "src_whoscored")
    monkeypatch.setenv("TRINO_PASSWORD", "shared-fixture")
    monkeypatch.setenv("TRINO_SRC_WHOSCORED_PASSWORD", "source-fixture")
    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path))
    with (
        patch("trino.dbapi.connect") as connect,
        patch("trino.auth.BasicAuthentication") as auth,
    ):
        repository = WhoScoredRepository()
        repository.trino.execute_query("SELECT 1")
        writer_manager = repository.writer._get_trino_manager()
        writer_manager._reset_connection()
        writer_manager._execute(
            "INSERT INTO iceberg.bronze.whoscored_matches VALUES (1)"
        )
    assert [item.kwargs["user"] for item in connect.call_args_list] == [
        "src_whoscored"
    ] * 2
    assert [item.args for item in auth.call_args_list] == [
        ("src_whoscored", "source-fixture")
    ] * 2


def _sql_catalog_factory(directory):
    warehouse = directory / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = directory / "catalog.db"

    def factory():
        return SqlCatalog(
            "whoscored_zero_trino",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    return factory


def _zero_trino_history_executor(directory, has_work):
    league = "fixture-league"
    seasons = [
        CatalogSeason(
            WhoScoredScope(league, slug, "split_year"),
            source_season_id=i,
            stage_ids=(1,),
            is_active=True,
        )
        for i, slug in enumerate(("2425", "2526", "2627"), 1)
    ]
    catalog = WhoScoredCatalog(
        (CatalogCompetition(league, tuple(seasons), True, tournament_id=2),)
    )
    with patch(
        "trino.dbapi.connect",
        side_effect=AssertionError("Trino must not be touched in Zero-Trino mode"),
    ):
        repository = WhoScoredRepository(
            catalog_factory=_sql_catalog_factory(directory)
        )
        checkpoint = MagicMock()
        checkpoint.reserve.side_effect = lambda items, now: (items[0], "fixture")
        checkpoint.parked.return_value = 0
        service = MagicMock()
        service.return_value.__enter__.return_value.sync_matches.return_value.attempted = 1
        report = history.run_chunk(
            catalog=catalog,
            repository=repository,
            checkpoint=checkpoint,
            service_cls=service,
            enabled=lambda: True,
            current_running=lambda: False,
            consume=lambda result: None,
            owns=lambda key: has_work,
            now=datetime(2026, 11, 19, tzinfo=timezone.utc),
        )
        assert bool(report.get("did_work")) == has_work


def test_three_history_executors_run_zero_trino_on_sql_catalog(
    monkeypatch, tmp_path
):
    monkeypatch.delenv("TRINO_SRC_WHOSCORED_PASSWORD", raising=False)
    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path))
    league = "fixture-league"
    seed_repo = WhoScoredRepository(
        catalog_factory=_sql_catalog_factory(tmp_path)
    )
    seed_repo.ensure_schema()
    for idx, slug in enumerate(("2425", "2526", "2627"), 1):
        seed_repo.commit_scope_bundle(
            league=league,
            season=slug,
            entity_group="schedule",
            datasets={
                "whoscored_schedule": [
                    {
                        "league": league,
                        "season": slug,
                        "game_id": 1000 + idx,
                        "game": "Home-Away",
                        "date": datetime(2026, 10, 1, 15, 0),
                        "status": 6,
                        "is_lineup_confirmed": True,
                        "match_is_opta": True,
                        "stage_id": 1,
                    }
                ]
            },
            distinct_keys={"whoscored_schedule": "game_id"},
            payload_sha256=f"{idx:064x}",
            raw_uris=[f"s3://raw/{slug}.json.gz"],
            checked_stage_ids=[1],
        )

    context = multiprocessing.get_context("spawn")
    for has_work in (True, False, False):
        process = context.Process(
            target=_zero_trino_history_executor, args=(tmp_path, has_work)
        )
        process.start()
        try:
            process.join(25)
            assert process.exitcode == 0
        finally:
            if process.is_alive():
                process.terminate()
                process.join(20)


def _history_executor(directory, has_work):
    league = "fixture-league"
    seasons = [
        CatalogSeason(
            WhoScoredScope(league, slug, "split_year"),
            source_season_id=i,
            stage_ids=(1,),
            is_active=True,
        )
        for i, slug in enumerate(("2425", "2526", "2627"), 1)
    ]
    catalog = WhoScoredCatalog(
        (CatalogCompetition(league, tuple(seasons), True, tournament_id=2),)
    )
    connection, cursor = MagicMock(), MagicMock()
    connection.cursor.return_value = cursor

    def execute(sql, *args):
        if "whoscored_scope_ingest_manifest" not in sql.lower():
            cursor.fetchall.return_value = [(1,)]
            return
        coverage = "closeable" in sql.lower()
        with (directory / "polls").open("a") as events:
            print("coverage" if coverage else "season", file=events)
        cursor.fetchall.return_value = (
            [(league, s.scope.season_id, 1, 0, 0, 0, [1], 0, None) for s in seasons]
            if coverage
            else [('{"__checked_stage_ids__":[1]}',)]
        )

    cursor.execute.side_effect = execute
    with patch("trino.dbapi.connect", return_value=connection):
        repository = WhoScoredRepository()
        repository.list_match_candidates = MagicMock(return_value=[1])
        repository.list_profile_candidates = MagicMock(return_value=[])
        repository.list_preview_candidates = MagicMock(return_value=[])
        checkpoint = MagicMock()
        checkpoint.reserve.side_effect = lambda items, now: (items[0], "fixture")
        checkpoint.parked.return_value = 0
        service = MagicMock()
        service.return_value.__enter__.return_value.sync_matches.return_value.attempted = 1
        report = history.run_chunk(
            catalog=catalog,
            repository=repository,
            checkpoint=checkpoint,
            service_cls=service,
            enabled=lambda: True,
            current_running=lambda: False,
            consume=lambda result: None,
            owns=lambda key: has_work,
            now=datetime(2026, 11, 19, tzinfo=timezone.utc),
        )
        assert bool(report.get("did_work")) == has_work


def test_three_history_executors_share_one_manifest_poll_including_pace(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("WHOSCORED_BRONZE_WRITER", "trino")
    monkeypatch.setenv("TRINO_USER", "src_whoscored")
    monkeypatch.setenv("TRINO_SRC_WHOSCORED_PASSWORD", "source-fixture")
    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path))
    context = multiprocessing.get_context("spawn")
    for has_work in (True, False, False):
        process = context.Process(target=_history_executor, args=(tmp_path, has_work))
        process.start()
        try:
            process.join(20)
            assert process.exitcode == 0
        finally:
            if process.is_alive():
                process.terminate()
                process.join(20)
    polls = (tmp_path / "polls").read_text().splitlines()
    assert (polls.count("coverage"), polls.count("season")) == (1, 0)
